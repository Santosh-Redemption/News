"""Idempotent CLI to clean snippets/junk, dual-embed, and re-cluster non-mock live DB articles.

Usage:
    uv run python -m app.scripts.recluster_backfill --dry-run
    uv run python -m app.scripts.recluster_backfill --apply
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ClusterMerge, NewsArticle, NewsCluster, Outlet
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.classifier import (
    ClassificationResult,
    EmbeddingCategoryClassifier,
    classify_article,
)
from app.pipeline.dedup_cluster import (
    BgeM3Embedder,
    WireDedupIndex,
    build_embedding_text,
    check_wire_duplicate,
)
from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
from app.pipeline.ingest import _clean_rss_snippet, compute_minhash_bytes
from app.pipeline.normalize import (
    clean_headline_for_matching,
    is_junk_section_page,
    normalize_bangla,
)
from app.pipeline.pair_verifier import ClusterPairVerifierProtocol, build_pair_verifier
from app.pipeline.scope_filter import check_article_scope
from app.worker import (
    _mark_article_filtered,
    _process_single_article,
    _should_reuse_title_embedding,
    consolidate_recent_clusters,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app.scripts.recluster_backfill")

_EM_DASH_SPLIT_RE = re.compile(r"\s+—\s+")
_BARE_SECTION_TITLES = frozenset(
    {
        "district",
        "business",
        "others",
        "news flash",
        "national",
        "sports",
        "entertainment",
        "politics",
        "economy",
        "international",
        "latest",
        "archive",
        "home",
    }
)
_BANDARBAN_KNF_PATTERN = (
    r"বান্দরবান|bandarban|কেএনএফ|\bknf\b|রুমা|\bruma\b|থানচি|\bthanchi\b|হাতিছড়া|হাতিছড়া"
)


@dataclass(slots=True)
class DbMetricsSnapshot:
    """Summary metrics for comparing before vs. after re-clustering."""

    seeded_mock_clusters: int
    seeded_mock_articles: int
    non_mock_articles_total: int
    non_mock_news_articles: int
    non_mock_snippet_articles: int
    non_mock_clusters_total: int
    non_mock_news_clusters: int
    empty_non_mock_clusters: int
    multi_outlet_news_clusters: int
    parent_links_total: int
    parent_links_backward: int
    parent_links_same_day: int
    bandarban_knf_clusters: int
    cluster_merges_count: int

    @property
    def multi_outlet_pct(self) -> float:
        if self.non_mock_news_clusters <= 0:
            return 0.0
        return (self.multi_outlet_news_clusters / self.non_mock_news_clusters) * 100.0


@dataclass(slots=True)
class ArticleHygienePlan:
    """Planned in-memory cleanup action for one non-mock article."""

    article_id: UUID
    is_junk: bool
    title: str
    title_norm: str
    title_clean_norm: str
    body: str
    body_norm: str
    body_quality: str
    body_was_polluted: bool
    quality_changed: bool
    title_clean_changed: bool
    minhash_sig: bytes | None


def clean_existing_snippet_body(
    article: NewsArticle,
    outlet: Outlet,
) -> ArticleHygienePlan:
    """Strip publisher-name snippet pollution, compute title_clean_norm, and flag junk pages."""
    raw_title = (article.title or "").strip()
    title_norm = normalize_bangla(raw_title)
    title_clean = clean_headline_for_matching(
        raw_title,
        outlet_name_en=outlet.name_en,
        outlet_name_bn=outlet.name_bn,
        domain=outlet.domain,
    )
    resolved_title_clean = title_clean or title_norm

    new_body = article.body or ""
    new_body_norm = normalize_bangla(new_body)
    new_quality = article.body_quality or "full"
    body_was_polluted = False

    if len(new_body_norm) < 350:
        parts = _EM_DASH_SPLIT_RE.split(new_body.strip(), maxsplit=1)
        if len(parts) == 2:
            left_norm = normalize_bangla(parts[0])
            right_norm = normalize_bangla(parts[1])
            right_clean = clean_headline_for_matching(
                right_norm,
                outlet_name_en=outlet.name_en,
                outlet_name_bn=outlet.name_bn,
                domain=outlet.domain,
            )
            if len(left_norm) <= 85 and (
                right_norm == title_norm
                or right_norm == resolved_title_clean
                or (right_clean and right_clean == resolved_title_clean)
            ):
                new_body = raw_title
                new_body_norm = title_norm
                new_quality = "snippet"
                body_was_polluted = True
            elif left_norm in (title_norm, resolved_title_clean):
                cleaned_right = _clean_rss_snippet(right_norm, raw_title, outlet)
                if len(cleaned_right) < 40:
                    new_body = raw_title
                    new_body_norm = title_norm
                    new_quality = "snippet"
                    body_was_polluted = True
                else:
                    new_body = cleaned_right
                    new_body_norm = cleaned_right
                    new_quality = "snippet"
                    body_was_polluted = True

    if not body_was_polluted and len(new_body_norm) < 240:
        # Check pure publisher-polluted snippets without em-dash (e.g. RSS description == outlet)
        cleaned_snip = _clean_rss_snippet(new_body_norm, raw_title, outlet)
        if not cleaned_snip and new_body_norm != title_norm:
            new_body = raw_title
            new_body_norm = title_norm
            new_quality = "snippet"
            body_was_polluted = True
        else:
            new_quality = "snippet"

    is_junk = is_junk_section_page(raw_title, new_body)
    if not is_junk and not title_clean:
        is_junk = True
    if not is_junk and len(new_body_norm) < 120:
        tc_cf = resolved_title_clean.casefold()
        outlet_cf = {
            normalize_bangla(x).casefold()
            for x in (outlet.name_en, outlet.name_bn, outlet.domain)
            if x
        }
        if tc_cf in _BARE_SECTION_TITLES or tc_cf in outlet_cf:
            is_junk = True

    new_minhash: bytes | None = None
    if body_was_polluted:
        new_minhash = compute_minhash_bytes(title_norm, new_body_norm)

    return ArticleHygienePlan(
        article_id=article.id,
        is_junk=is_junk,
        title=raw_title,
        title_norm=title_norm,
        title_clean_norm=resolved_title_clean,
        body=new_body,
        body_norm=new_body_norm,
        body_quality=new_quality,
        body_was_polluted=body_was_polluted,
        quality_changed=(new_quality != (article.body_quality or "full")),
        title_clean_changed=((article.title_clean_norm or "") != resolved_title_clean),
        minhash_sig=new_minhash,
    )


async def collect_db_metrics(session: AsyncSession) -> DbMetricsSnapshot:
    """Compute baseline/post-backfill clustering & thread invariants from live DB."""
    mock_clusters = int(
        (
            await session.execute(
                select(func.count(NewsCluster.id)).where(NewsCluster.is_seeded_mock.is_(True))
            )
        ).scalar_one()
    )
    mock_articles = int(
        (
            await session.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM news_articles a
                    JOIN news_clusters c ON a.cluster_id = c.id
                    WHERE c.is_seeded_mock IS TRUE
                    """
                )
            )
        ).scalar_one()
    )
    non_mock_art_row = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE a.content_type = 'news') AS news_cnt,
                    COUNT(*) FILTER (WHERE a.body_quality = 'snippet') AS snippet_cnt
                FROM news_articles a
                LEFT JOIN news_clusters c ON a.cluster_id = c.id
                WHERE c.is_seeded_mock IS NULL OR c.is_seeded_mock IS FALSE
                """
            )
        )
    ).one()
    non_mock_clusters_row = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE content_type = 'news') AS news_cnt
                FROM news_clusters
                WHERE is_seeded_mock IS FALSE
                """
            )
        )
    ).one()
    empty_non_mock = int(
        (
            await session.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM news_clusters c
                    WHERE c.is_seeded_mock IS FALSE
                      AND NOT EXISTS (
                          SELECT 1 FROM news_articles a WHERE a.cluster_id = c.id
                      )
                    """
                )
            )
        ).scalar_one()
    )
    multi_outlet = int(
        (
            await session.execute(
                text(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT c.id
                        FROM news_clusters c
                        JOIN news_articles a ON a.cluster_id = c.id
                        WHERE c.is_seeded_mock IS FALSE
                          AND c.content_type = 'news'
                          AND a.is_wire_duplicate IS FALSE
                        GROUP BY c.id
                        HAVING COUNT(DISTINCT a.outlet_id) >= 2
                    ) sub
                    """
                )
            )
        ).scalar_one()
    )
    parent_row = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE c.parent_cluster_id IS NOT NULL) AS total_links,
                    COUNT(*) FILTER (
                        WHERE p.id IS NOT NULL AND c.published_time < p.published_time
                    ) AS backward_links,
                    COUNT(*) FILTER (
                        WHERE p.id IS NOT NULL
                          AND ABS(EXTRACT(EPOCH FROM (c.published_time - p.published_time))) < 86400
                    ) AS same_day_links
                FROM news_clusters c
                LEFT JOIN news_clusters p ON p.id = c.parent_cluster_id
                WHERE c.is_seeded_mock IS FALSE
                  AND c.content_type = 'news'
                """
            )
        )
    ).one()
    bandarban_knf = int(
        (
            await session.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM news_clusters c
                    WHERE c.is_seeded_mock IS FALSE
                      AND c.content_type = 'news'
                      AND (
                          c.district_id = 'BD2003'
                          OR COALESCE(c.headline_bn, '') ~* :pat
                          OR COALESCE(c.headline_en, '') ~* :pat
                      )
                    """
                ),
                {"pat": _BANDARBAN_KNF_PATTERN},
            )
        ).scalar_one()
    )
    merges_cnt = int(
        (await session.execute(select(func.count(ClusterMerge.absorbed_cluster_id)))).scalar_one()
    )

    return DbMetricsSnapshot(
        seeded_mock_clusters=mock_clusters,
        seeded_mock_articles=mock_articles,
        non_mock_articles_total=int(non_mock_art_row[0]),
        non_mock_news_articles=int(non_mock_art_row[1]),
        non_mock_snippet_articles=int(non_mock_art_row[2]),
        non_mock_clusters_total=int(non_mock_clusters_row[0]),
        non_mock_news_clusters=int(non_mock_clusters_row[1]),
        empty_non_mock_clusters=empty_non_mock,
        multi_outlet_news_clusters=multi_outlet,
        parent_links_total=int(parent_row[0]),
        parent_links_backward=int(parent_row[1]),
        parent_links_same_day=int(parent_row[2]),
        bandarban_knf_clusters=bandarban_knf,
        cluster_merges_count=merges_cnt,
    )


def _format_summary_table(
    before: DbMetricsSnapshot,
    after: DbMetricsSnapshot | None = None,
) -> str:
    """Format a concise markdown-style before/after summary table."""
    rows: list[tuple[str, str, str]] = [
        (
            "Seeded mock clusters (untouched)",
            f"{before.seeded_mock_clusters} ({before.seeded_mock_articles} arts)",
            f"{after.seeded_mock_clusters} ({after.seeded_mock_articles} arts)" if after else "-",
        ),
        (
            "Non-mock articles (total / news)",
            f"{before.non_mock_articles_total} / {before.non_mock_news_articles}",
            f"{after.non_mock_articles_total} / {after.non_mock_news_articles}" if after else "-",
        ),
        (
            "Non-mock snippet articles",
            str(before.non_mock_snippet_articles),
            str(after.non_mock_snippet_articles) if after else "-",
        ),
        (
            "Non-mock news clusters",
            str(before.non_mock_news_clusters),
            str(after.non_mock_news_clusters) if after else "-",
        ),
        (
            "Non-mock total clusters (incl. opinion)",
            str(before.non_mock_clusters_total),
            str(after.non_mock_clusters_total) if after else "-",
        ),
        (
            "Empty non-mock clusters",
            str(before.empty_non_mock_clusters),
            str(after.empty_non_mock_clusters) if after else "-",
        ),
        (
            "Multi-outlet news clusters (>=2)",
            f"{before.multi_outlet_news_clusters} ({before.multi_outlet_pct:.1f}%)",
            f"{after.multi_outlet_news_clusters} ({after.multi_outlet_pct:.1f}%)"
            if after
            else "-",
        ),
        (
            "parent_cluster_id links (total)",
            str(before.parent_links_total),
            str(after.parent_links_total) if after else "-",
        ),
        (
            "Backward parent_cluster_id links",
            str(before.parent_links_backward),
            str(after.parent_links_backward) if after else "-",
        ),
        (
            "Same-day (<24h) parent links",
            str(before.parent_links_same_day),
            str(after.parent_links_same_day) if after else "-",
        ),
        (
            "Bandarban / KNF news clusters",
            str(before.bandarban_knf_clusters),
            str(after.bandarban_knf_clusters) if after else "-",
        ),
        (
            "cluster_merges redirects recorded",
            str(before.cluster_merges_count),
            str(after.cluster_merges_count) if after else "-",
        ),
    ]
    w_metric = max(len(r[0]) for r in rows)
    w_before = max(len("Before"), max(len(r[1]) for r in rows))
    w_after = max(len("After"), max(len(r[2]) for r in rows))

    header = f"| {'Metric':<{w_metric}} | {'Before':>{w_before}} | {'After':>{w_after}} |"
    sep = f"|{'-' * (w_metric + 2)}|{'-' * (w_before + 2)}|{'-' * (w_after + 2)}|"
    lines = [header, sep]
    for metric, b_val, a_val in rows:
        lines.append(f"| {metric:<{w_metric}} | {b_val:>{w_before}} | {a_val:>{w_after}} |")
    return "\n".join(lines)


async def run_backfill(
    *,
    apply: bool = False,
    batch_size: int = 32,
    verifier_mode: str = "auto",
) -> tuple[DbMetricsSnapshot, DbMetricsSnapshot | None]:
    """Execute dry-run inspection or full live DB hygiene + dual-embed + re-cluster backfill."""
    embedder = BgeM3Embedder()
    active_verifier: ClusterPairVerifierProtocol = (
        build_pair_verifier() if verifier_mode == "auto" else build_pair_verifier(verifier_mode)
    )

    async with AsyncSessionLocal() as session:
        before = await collect_db_metrics(session)

        mock_cluster_ids = list(
            (
                await session.execute(
                    select(NewsCluster.id).where(NewsCluster.is_seeded_mock.is_(True))
                )
            )
            .scalars()
            .all()
        )

        non_mock_stmt = select(NewsArticle, Outlet).join(
            Outlet, NewsArticle.outlet_id == Outlet.id
        )
        if mock_cluster_ids:
            non_mock_stmt = non_mock_stmt.where(
                or_(
                    NewsArticle.cluster_id.is_(None),
                    NewsArticle.cluster_id.not_in(mock_cluster_ids),
                )
            )
        non_mock_stmt = non_mock_stmt.order_by(
            NewsArticle.published_time.asc(),
            Outlet.tier.asc(),
            NewsArticle.id.asc(),
        )
        non_mock_rows = list((await session.execute(non_mock_stmt)).all())

        plans = [clean_existing_snippet_body(art, outlet) for art, outlet in non_mock_rows]
        junk_plans = [p for p in plans if p.is_junk]
        polluted_plans = [p for p in plans if not p.is_junk and p.body_was_polluted]
        snippet_plans = [p for p in plans if not p.is_junk and p.body_quality == "snippet"]
        title_clean_updates = [p for p in plans if not p.is_junk and p.title_clean_changed]
        surviving_plans = [p for p in plans if not p.is_junk]

        mode_label = "APPLY (LIVE WRITE)" if apply else "DRY-RUN (NO WRITES)"
        print("\n=== Recluster Backfill Plan ===")
        print(f"Mode                         : {mode_label}")
        print(f"Embedder backend             : {embedder.active_backend}")
        print(f"Verifier mode                : {verifier_mode} ({type(active_verifier).__name__})")
        print(
            f"Seeded mocks protected       : {len(mock_cluster_ids)} clusters "
            f"({before.seeded_mock_articles} articles)"
        )
        print(f"Non-mock articles inspected  : {len(non_mock_rows)}")
        print(f"Junk pages to remove         : {len(junk_plans)}")
        print(f"Polluted snippets to clean   : {len(polluted_plans)}")
        print(f"Articles -> body_quality=snip: {len(snippet_plans)}")
        print(f"title_clean_norm to populate : {len(title_clean_updates)}")
        print(f"Surviving articles to rebuild: {len(surviving_plans)}")
        if junk_plans:
            print("Sample junk titles to remove :")
            for jp in junk_plans[:10]:
                print(f"  - {jp.title[:90]}")

        if not apply:
            print("\n=== Baseline Live DB Metrics (Dry-Run) ===")
            print(_format_summary_table(before, None))
            return before, None

        # --- APPLY PHASE ---
        logger.info(
            "Starting live DB hygiene & reset (preserving %d seeded mocks)...",
            len(mock_cluster_ids),
        )

        junk_ids = [p.article_id for p in junk_plans]
        if junk_ids:
            await session.execute(
                update(NewsArticle)
                .where(NewsArticle.duplicate_of_article_id.in_(junk_ids))
                .values(duplicate_of_article_id=None)
            )
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(junk_ids)))

        plan_by_id = {p.article_id: p for p in surviving_plans}
        surviving_ids = [p.article_id for p in surviving_plans]

        # Apply cleaned snippet bodies, quality, title_clean_norm, minhash_sig, and reset state.
        for art, _ in non_mock_rows:
            plan = plan_by_id.get(art.id)
            if plan is None:
                continue
            art.title_norm = plan.title_norm
            art.title_clean_norm = plan.title_clean_norm
            if plan.body_was_polluted:
                art.body = plan.body
                art.body_norm = plan.body_norm
                if plan.minhash_sig is not None:
                    art.minhash_sig = plan.minhash_sig
            art.body_quality = plan.body_quality
            art.cluster_id = None
            art.is_wire_duplicate = False
            art.duplicate_of_article_id = None
            art.dense_embedding = None
            art.title_embedding = None
            art.pipeline_status = "ingested"

        await session.flush()

        # Reset non-mock cluster_merges & non-mock clusters (revisions cascade automatically).
        if mock_cluster_ids:
            await session.execute(
                delete(ClusterMerge).where(ClusterMerge.survivor_cluster_id.not_in(mock_cluster_ids))
            )
        else:
            await session.execute(delete(ClusterMerge))

        await session.execute(delete(NewsCluster).where(NewsCluster.is_seeded_mock.is_(False)))
        await session.commit()
        logger.info(
            "Reset complete: deleted %d junk articles & rebuilt clean state for %d articles.",
            len(junk_ids),
            len(surviving_ids),
        )

    # Re-load surviving non-mock articles chronologically and run dual-vector batch encoding.
    async with AsyncSessionLocal() as session:
        gazetteer = await GeoGazetteer.from_db(session)
        active_emb_cls = EmbeddingCategoryClassifier.load_default()
        null_ner = NullLocationNer()

        art_stmt = (
            select(NewsArticle, Outlet)
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .where(NewsArticle.id.in_(surviving_ids))
            .order_by(
                NewsArticle.published_time.asc(),
                Outlet.tier.asc(),
                NewsArticle.id.asc(),
            )
        )
        rows = list((await session.execute(art_stmt)).all())
        ordered_ids = [art.id for art, _ in rows]
        outlet_by_id = {art.id: outlet for art, outlet in rows}
        tier_by_id = {art.id: int(outlet.tier) for art, outlet in rows}

        lsh_index = WireDedupIndex()
        pre_cls_by_id: dict[UUID, ClassificationResult] = {}
        pre_dup_of_by_id: dict[UUID, UUID] = {}
        encode_jobs: list[tuple[UUID, str, str]] = []

        for art, outlet in rows:
            title_clean = art.title_clean_norm or art.title_norm
            cls_res = classify_article(
                art.title,
                art.body,
                url=art.url,
                rss_categories=art.rss_categories,
                outlet_id=art.outlet_id,
            )
            scope_dec = check_article_scope(
                art.title,
                art.body,
                url=art.url,
                rss_categories=art.rss_categories,
                outlet_id=art.outlet_id,
                classification=cls_res,
            )
            if not scope_dec.in_scope:
                await _mark_article_filtered(session, art, cls_res)
                continue

            pre_cls_by_id[art.id] = cls_res
            dup_of_id = await check_wire_duplicate(session, art, lsh_index=lsh_index)
            if dup_of_id is not None:
                while dup_of_id in pre_dup_of_by_id:
                    dup_of_id = pre_dup_of_by_id[dup_of_id]
                pre_dup_of_by_id[art.id] = dup_of_id
                continue

            lsh_index.add_article(
                art.id,
                art.minhash_sig,
                art.published_time,
                int(outlet.tier),
                outlet_id=art.outlet_id,
                title_clean_norm=title_clean,
                body_quality=art.body_quality,
                body_norm=art.body_norm,
            )

            if cls_res.content_type != "news":
                continue

            if _should_reuse_title_embedding(
                title_clean, art.title_norm, art.body_norm, art.body_quality
            ):
                encode_jobs.append((art.id, "both", title_clean))
            else:
                encode_jobs.append((art.id, "title", title_clean))
                encode_jobs.append(
                    (art.id, "body", build_embedding_text(title_clean, art.body_norm))
                )

        encode_jobs.sort(key=lambda item: len(item[2]))
        vec_by_id: dict[UUID, list[float]] = {}
        title_vec_by_id: dict[UUID, list[float]] = {}

        logger.info(
            "Dual-encoding %d inputs across %d original news articles (%d wire dups skipped)...",
            len(encode_jobs),
            len({job[0] for job in encode_jobs}),
            len(pre_dup_of_by_id),
        )
        for start in range(0, len(encode_jobs), batch_size):
            chunk = encode_jobs[start : start + batch_size]
            texts = [row[2] for row in chunk]
            encoded = await asyncio.to_thread(embedder.encode, texts)
            for (art_id, kind, _), vec in zip(chunk, encoded, strict=True):
                vec_list = [float(x) for x in vec]
                if kind == "both":
                    vec_by_id[art_id] = vec_list
                    title_vec_by_id[art_id] = list(vec_list)
                elif kind == "title":
                    title_vec_by_id[art_id] = vec_list
                else:
                    vec_by_id[art_id] = vec_list
            done = min(start + batch_size, len(encode_jobs))
            if done % (batch_size * 10) == 0 or done == len(encode_jobs):
                logger.info("Encoded %d/%d texts...", done, len(encode_jobs))

        await session.commit()

        # Re-cluster chronologically with periodic commits.
        in_scope_ids = [aid for aid in ordered_ids if aid in pre_cls_by_id]
        processed = 0
        failed = 0
        total = len(in_scope_ids)
        for idx, art_id in enumerate(in_scope_ids, start=1):
            article = await session.get(NewsArticle, art_id)
            if article is None or article.pipeline_status == "filtered":
                continue
            try:
                async with session.begin_nested():
                    await _process_single_article(
                        session,
                        article,
                        gazetteer,
                        embedder,
                        precomputed_vec=vec_by_id.get(art_id),
                        precomputed_title_vec=title_vec_by_id.get(art_id),
                        precomputed_cls=pre_cls_by_id.get(art_id),
                        precomputed_dup_of_id=pre_dup_of_by_id.get(art_id),
                        skip_dup_check=True,
                        lsh_index=lsh_index,
                        ner=null_ner,
                        outlet_tier=tier_by_id.get(art_id),
                        outlet=outlet_by_id.get(art_id),
                        emb_classifier=active_emb_cls,
                        verifier=active_verifier,
                    )
                processed += 1
            except Exception as exc:
                logger.exception("Backfill failed on article %s: %s", art_id, exc)
                article.pipeline_status = "failed"
                failed += 1

            if idx % 50 == 0 or idx == total:
                await session.commit()
                logger.info(
                    "Clustered %d/%d articles (processed=%d, failed=%d)...",
                    idx,
                    total,
                    processed,
                    failed,
                )

        # Post-pass 48h consolidation across all rebuilt non-mock news clusters.
        logger.info("Running 48h cluster consolidation across rebuilt non-mock clusters...")
        merged_count = await consolidate_recent_clusters(
            session,
            gazetteer=gazetteer,
            verifier=active_verifier,
            emb_classifier=active_emb_cls,
            lookback_hours=48,
            include_all_active=True,
        )
        await session.commit()
        logger.info("Consolidation complete: merged %d split clusters.", merged_count)

        # Clean any empty non-mock clusters (defensive sweep).
        empty_del = await session.execute(
            text(
                """
                DELETE FROM news_clusters c
                WHERE c.is_seeded_mock IS FALSE
                  AND NOT EXISTS (
                      SELECT 1 FROM news_articles a WHERE a.cluster_id = c.id
                  )
                """
            )
        )
        if empty_del.rowcount:
            logger.info("Removed %d empty non-mock clusters.", empty_del.rowcount)
        await session.commit()

        after = await collect_db_metrics(session)

    print("\n=== Live DB Recluster Backfill Summary ===")
    print(_format_summary_table(before, after))
    return before, after


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Clean snippets/junk, dual-embed, and re-cluster non-mock live DB articles."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect DB & print planned hygiene/baseline metrics without writing (default).",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Apply hygiene, dual-vector re-embedding, clustering, and consolidation to live DB.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=32,
        help="Batch size for BGE-M3 dual-vector encoding (default: 32).",
    )
    parser.add_argument(
        "--verifier",
        choices=("auto", "rules", "hybrid"),
        default="auto",
        help="Grey-zone pair verifier mode (default: auto from config).",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> None:
    try:
        await run_backfill(
            apply=bool(args.apply),
            batch_size=max(1, int(args.batch_size)),
            verifier_mode=str(args.verifier),
        )
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for `python -m app.scripts.recluster_backfill`."""
    args = _parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()
