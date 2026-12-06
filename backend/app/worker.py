"""Background ingestion and news intelligence worker (--once or APScheduler daemon)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
from uuid import UUID

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import NewsArticle, NewsCluster, Outlet
from app.db.repositories import list_cluster_articles
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.classifier import (
    NEWS_CATEGORIES,
    ClassificationResult,
    EmbeddingCategoryClassifier,
    classify_article,
    fuse_lexical_and_embedding,
    resolve_cluster_classification,
)
from app.pipeline.dedup_cluster import (
    WIRE_DEDUP_WINDOW_HOURS,
    BgeM3Embedder,
    EmbedderProtocol,
    WireDedupIndex,
    build_embedding_text,
    check_wire_duplicate,
    find_matching_cluster,
    find_parent_cluster,
    update_centroid,
)
from app.pipeline.event_time import (
    EventTimeResult,
    extract_event_time_detailed,
    resolve_cluster_event_time,
)
from app.pipeline.geocoder import (
    GeocodeResult,
    GeoGazetteer,
    LazyTransformerLocationNer,
    LocationNerProtocol,
)
from app.pipeline.ingest import poll_due_outlets
from app.pipeline.summarizer import (
    SummarySynthesisResult,
    apply_cluster_summary_and_emit,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app.worker")

_TIME_CONF_RANK: dict[str, int] = {"fallback": 0, "medium": 1, "high": 2}
_VALID_NEWS_CATEGORIES = frozenset(NEWS_CATEGORIES)
_LLM_CLASSIFIER_CONF_THRESHOLD = 0.5


def _point_wkt(coords: tuple[float, float] | None) -> str | None:
    """Format (lon, lat) tuple as EWKT point for GeoAlchemy2."""
    if coords is None:
        return None
    lon, lat = coords
    return f"SRID=4326;POINT({lon} {lat})"


def _should_generalize_cluster_to_national(
    cluster: NewsCluster,
    district_mentions: list[str],
) -> bool:
    """Return True if non-Exact cluster spans >=3 districts with no single dominant locus."""
    if cluster.location_precision in ("National", "Exact"):
        return False
    counts = Counter(district_mentions)
    if len(counts) < 3:
        return False
    top_two = counts.most_common(2)
    return top_two[0][1] < top_two[1][1] * 2


def _matches_ambiguous_upazila(
    regeo: GeocodeResult,
    gazetteer: GeoGazetteer,
    ambiguous_upazilas: list[str] | None,
) -> bool:
    """Return True if regeo resolved to one of the ambiguous upazilas (by name or P-code)."""
    if not ambiguous_upazilas:
        return False
    ambig_norm = {item.strip().lower() for item in ambiguous_upazilas if item and item.strip()}
    if not ambig_norm:
        return False
    if regeo.upazila_id and regeo.upazila_id.lower() in ambig_norm:
        return True
    if regeo.locality_name_en and regeo.locality_name_en.strip().lower() in ambig_norm:
        return True
    if regeo.upazila_id:
        upz = gazetteer.upazilas.get(regeo.upazila_id)
        if upz is not None:
            upz_en = upz.name_en.strip().lower()
            if upz_en in ambig_norm or any(upz_en.startswith(f"{a} ") for a in ambig_norm):
                return True
            if upz.name_bn_norm.strip().lower() in ambig_norm:
                return True
    return False


def apply_llm_low_confidence_verification(
    cluster: NewsCluster,
    synth: SummarySynthesisResult,
    *,
    gazetteer: GeoGazetteer,
    cls_confidence: float,
    ambiguous_upazilas: list[str] | None = None,
    language: str = "bn",
) -> None:
    """Apply §5 LLM suggestions ONLY on low deterministic confidence via deterministic re-parsing.

    Never invents P-codes, coordinates, or raw timestamps: every phrase is resolved through
    ``extract_event_time_detailed`` and ``gazetteer.geocode``.
    """
    if not synth.used_llm:
        return

    # 1. Event time re-parsing when deterministic confidence is fallback or medium.
    if (
        synth.event_time_phrase
        and cluster.event_time_confidence in ("fallback", "medium")
    ):
        reparsed = extract_event_time_detailed(
            synth.event_time_phrase,
            "",
            cluster.published_time,
        )
        curr_rank = _TIME_CONF_RANK.get(cluster.event_time_confidence, 0)
        new_rank = _TIME_CONF_RANK.get(reparsed.confidence, 0)
        if new_rank > curr_rank or (
            new_rank == curr_rank
            and new_rank > 0
            and cluster.event_time_evidence is None
            and reparsed.evidence is not None
        ):
            cluster.event_time = reparsed.event_time
            cluster.event_time_confidence = reparsed.confidence
            cluster.event_time_evidence = reparsed.evidence

    # 2. Location re-geocoding when cluster is National or had ambiguous duplicate upazilas.
    has_ambiguous = bool(ambiguous_upazilas)
    if synth.location_phrase and (
        cluster.location_precision == "National" or has_ambiguous
    ):
        regeo = gazetteer.geocode(
            synth.location_phrase,
            "",
            language=language,
            ner=None,
        )
        if (
            regeo.location_precision != "National"
            and regeo.district_id is not None
            and regeo.coordinates is not None
        ):
            if cluster.location_precision == "National":
                cluster.location_precision = regeo.location_precision
                cluster.district_id = regeo.district_id
                cluster.upazila_id = regeo.upazila_id
                cluster.resolved_landmark = regeo.resolved_landmark
                cluster.geom = _point_wkt(regeo.coordinates)
                cluster.locality_name_en = regeo.locality_name_en
                cluster.locality_name_bn = regeo.locality_name_bn
            elif has_ambiguous and regeo.location_precision in ("Upazila", "Exact"):
                # Settle ambiguous upazila when re-geocoding pins a concrete upazila/exact spot.
                if (
                    cluster.district_id is None
                    or regeo.district_id == cluster.district_id
                    or _matches_ambiguous_upazila(regeo, gazetteer, ambiguous_upazilas)
                ):
                    cluster.location_precision = regeo.location_precision
                    cluster.district_id = regeo.district_id
                    cluster.upazila_id = regeo.upazila_id
                    cluster.resolved_landmark = regeo.resolved_landmark
                    cluster.geom = _point_wkt(regeo.coordinates)
                    if regeo.locality_name_en is not None:
                        cluster.locality_name_en = regeo.locality_name_en
                        cluster.locality_name_bn = regeo.locality_name_bn

    # 3. Category verification when deterministic classifier confidence is below threshold.
    if (
        cls_confidence < _LLM_CLASSIFIER_CONF_THRESHOLD
        and synth.suggested_category is not None
        and synth.suggested_category in _VALID_NEWS_CATEGORIES
    ):
        cluster.category = synth.suggested_category
        if synth.suggested_subcategory and cluster.subcategory is None:
            cluster.subcategory = synth.suggested_subcategory


def _upgrade_cluster_location(
    cluster: NewsCluster,
    geo_res: GeocodeResult,
) -> None:
    """Refine cluster precision and sub-upazila locality when a joining article is more specific."""
    if geo_res.district_id != cluster.district_id:
        return

    if cluster.location_precision == "District-wide" and geo_res.location_precision in (
        "Exact",
        "Upazila",
    ):
        cluster.location_precision = geo_res.location_precision
        cluster.upazila_id = geo_res.upazila_id
        cluster.resolved_landmark = geo_res.resolved_landmark
        cluster.geom = _point_wkt(geo_res.coordinates)
        cluster.locality_name_en = geo_res.locality_name_en
        cluster.locality_name_bn = geo_res.locality_name_bn
        return

    if cluster.location_precision == "Upazila" and geo_res.location_precision == "Exact":
        cluster.location_precision = "Exact"
        if geo_res.upazila_id is not None:
            cluster.upazila_id = geo_res.upazila_id
        cluster.resolved_landmark = geo_res.resolved_landmark
        cluster.geom = _point_wkt(geo_res.coordinates)
        if geo_res.locality_name_en is not None:
            cluster.locality_name_en = geo_res.locality_name_en
            cluster.locality_name_bn = geo_res.locality_name_bn
        return

    if (
        cluster.location_precision in ("Upazila", "Exact")
        and cluster.locality_name_en is None
        and geo_res.locality_name_en is not None
    ):
        cluster.locality_name_en = geo_res.locality_name_en
        cluster.locality_name_bn = geo_res.locality_name_bn


def _maybe_fuse_embedding_cls(
    lex: ClassificationResult,
    vec: list[float] | object | None,
    emb_classifier: EmbeddingCategoryClassifier | None,
) -> ClassificationResult:
    """Fuse lexical/URL classification with calibrated embedding probs when available."""
    if emb_classifier is None or not emb_classifier.is_fitted or vec is None:
        return lex
    if len(vec) != emb_classifier._dim:  # type: ignore[arg-type]
        return lex
    emb_probs = emb_classifier.predict_proba(vec)  # type: ignore[arg-type]
    return fuse_lexical_and_embedding(
        lex,
        emb_probs,
        min_emb_conf=emb_classifier.min_emb_conf,
        override_high_lex_conf=emb_classifier.override_high_lex_conf,
    )


async def _process_single_article(
    session: AsyncSession,
    article: NewsArticle,
    gazetteer: GeoGazetteer,
    embedder: EmbedderProtocol,
    *,
    precomputed_vec: list[float] | None = None,
    precomputed_cls: ClassificationResult | None = None,
    precomputed_dup_of_id: UUID | None = None,
    skip_dup_check: bool = False,
    lsh_index: WireDedupIndex | None = None,
    ner: LocationNerProtocol | None = None,
    outlet_tier: int | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> None:
    """Run dedup, geo/time/category extraction, clustering, consensus, and summarization."""
    cls_res: ClassificationResult = precomputed_cls or await asyncio.to_thread(
        classify_article,
        article.title,
        article.body,
        url=article.url,
        rss_categories=article.rss_categories,
        outlet_id=article.outlet_id,
    )
    article.content_type = cls_res.content_type
    article.subcategory = cls_res.subcategory

    if skip_dup_check:
        dup_of_id = precomputed_dup_of_id
    else:
        dup_of_id = await check_wire_duplicate(session, article, lsh_index=lsh_index)

    if dup_of_id is not None:
        orig = await session.get(NewsArticle, dup_of_id)
        article.is_wire_duplicate = True
        article.duplicate_of_article_id = dup_of_id
        if orig is not None and orig.cluster_id is not None:
            article.cluster_id = orig.cluster_id
            article.pipeline_status = "completed"
            cluster = await session.get(NewsCluster, orig.cluster_id)
            if cluster is not None:
                await session.flush()
                await apply_cluster_summary_and_emit(
                    session,
                    cluster,
                    trigger_article_ids=[article.id],
                )
        else:
            article.pipeline_status = "completed"
        return

    time_res: EventTimeResult = await asyncio.to_thread(
        extract_event_time_detailed,
        article.title,
        article.body,
        article.published_time,
        body_quality=article.body_quality,
    )
    article.extracted_event_time = time_res.event_time
    article.extracted_time_conf = time_res.confidence
    article.extracted_event_time_evidence = time_res.evidence

    # Non-news content (opinion, editorial, feature, analysis): skip bge-m3 encoding & Map pins.
    # Store as standalone National cluster with content_type set so Portal shows it & Map hides it.
    if cls_res.content_type != "news":
        article.extracted_district_ids = []
        article.primary_district_id = None
        article.primary_upazila_id = None
        article.primary_landmark_id = None
        article.extracted_locality_en = None
        article.extracted_locality_bn = None

        standalone_cluster = NewsCluster(
            parent_cluster_id=None,
            district_id=None,
            upazila_id=None,
            locality_name_en=None,
            locality_name_bn=None,
            location_precision="National",
            resolved_landmark=None,
            geom=None,
            category=cls_res.category,
            subcategory=cls_res.subcategory,
            content_type=cls_res.content_type,
            is_travel_alert=False,
            event_time=time_res.event_time,
            event_time_confidence=time_res.confidence,
            event_time_evidence=time_res.evidence,
            published_time=article.published_time,
            last_article_time=article.published_time,
            headline_en=article.title,
            headline_bn=article.title,
            summary_en="",
            summary_bn="",
            trust_score=Decimal("0.0"),
            source_tier_breakdown={},
            fact_attributions=[],
            centroid_embedding=None,
            is_seeded_mock=False,
            current_revision_no=1,
        )
        session.add(standalone_cluster)
        await session.flush()

        article.cluster_id = standalone_cluster.id
        article.pipeline_status = "completed"
        await session.flush()

        await apply_cluster_summary_and_emit(
            session,
            standalone_cluster,
            trigger_article_ids=[article.id],
        )
        if lsh_index is not None:
            tier_val = outlet_tier
            if tier_val is None:
                outlet_row = await session.get(Outlet, article.outlet_id)
                tier_val = int(outlet_row.tier) if outlet_row is not None else 2
            lsh_index.add_article(
                article.id, article.minhash_sig, article.published_time, tier_val
            )
        return

    geo_res: GeocodeResult = await asyncio.to_thread(
        gazetteer.geocode,
        article.title,
        article.body,
        language=article.language,
        ner=ner,
    )

    if precomputed_vec is not None:
        vec = precomputed_vec
    elif article.dense_embedding is not None:
        vec = [float(x) for x in article.dense_embedding]
    else:
        emb_text = build_embedding_text(article.title_norm, article.body_norm)
        raw_vecs = await asyncio.to_thread(embedder.encode, [emb_text])
        vec = [float(x) for x in raw_vecs[0]]

    if emb_classifier is not None:
        cls_res = _maybe_fuse_embedding_cls(cls_res, vec, emb_classifier)
        article.content_type = cls_res.content_type
        article.subcategory = cls_res.subcategory

    article.extracted_district_ids = geo_res.extracted_district_ids
    article.primary_district_id = geo_res.district_id
    article.primary_upazila_id = geo_res.upazila_id
    article.primary_landmark_id = geo_res.landmark_id
    article.extracted_locality_en = geo_res.locality_name_en
    article.extracted_locality_bn = geo_res.locality_name_bn
    article.dense_embedding = vec
    article.pipeline_status = "embedded"
    await session.flush()

    if lsh_index is not None:
        tier_val = outlet_tier
        if tier_val is None:
            outlet_row = await session.get(Outlet, article.outlet_id)
            tier_val = int(outlet_row.tier) if outlet_row is not None else 2
        lsh_index.add_article(
            article.id, article.minhash_sig, article.published_time, tier_val
        )

    matched_cluster = await find_matching_cluster(
        session,
        vec,
        article.published_time,
        geo_res.district_id,
        geo_res.upazila_id,
        geo_res.extracted_district_ids,
    )

    if matched_cluster is not None:
        prev_event_time = matched_cluster.event_time
        prev_precision = matched_cluster.location_precision
        prev_district_id = matched_cluster.district_id

        orig_count_res = await session.execute(
            select(func.count(NewsArticle.id)).where(
                NewsArticle.cluster_id == matched_cluster.id,
                NewsArticle.is_wire_duplicate.is_(False),
            )
        )
        orig_count = int(orig_count_res.scalar_one() or 0)

        existing_centroid = (
            list(matched_cluster.centroid_embedding)
            if matched_cluster.centroid_embedding is not None
            else None
        )
        matched_cluster.centroid_embedding = update_centroid(
            existing_centroid, vec, orig_count
        )
        if article.published_time < matched_cluster.published_time:
            matched_cluster.published_time = article.published_time

        current_last = matched_cluster.last_article_time or matched_cluster.published_time
        matched_cluster.last_article_time = max(current_last, article.published_time)

        article.cluster_id = matched_cluster.id
        article.pipeline_status = "completed"
        await session.flush()

        originals = await list_cluster_articles(
            session, matched_cluster.id, include_wire_duplicates=False
        )

        # B5 consensus: recompute event_time, confidence, and evidence across original articles.
        time_candidates = [
            (
                art.extracted_event_time or art.published_time,
                art.extracted_time_conf or "fallback",
                art.extracted_event_time_evidence,
                art.outlet_id,
            )
            for art, _ in originals
        ]
        if time_candidates:
            c_time, c_conf, c_ev = resolve_cluster_event_time(time_candidates)
            matched_cluster.event_time = c_time
            matched_cluster.event_time_confidence = c_conf
            matched_cluster.event_time_evidence = c_ev

        # B5 consensus: recompute category, subcategory, content_type, and travel alert.
        cls_votes: list[tuple[str, str | None, str, int, float]] = []
        max_cls_conf = cls_res.confidence
        any_travel = bool(matched_cluster.is_travel_alert or cls_res.is_travel_alert)
        for art, outlet in originals:
            if art.id == article.id:
                art_cls = cls_res
            else:
                art_cls = await asyncio.to_thread(
                    classify_article,
                    art.title,
                    art.body,
                    url=art.url,
                    rss_categories=art.rss_categories,
                    outlet_id=art.outlet_id,
                )
                if emb_classifier is not None and art.dense_embedding is not None:
                    art_cls = _maybe_fuse_embedding_cls(
                        art_cls, [float(x) for x in art.dense_embedding], emb_classifier
                    )
            cls_votes.append(
                (
                    art_cls.category,
                    art_cls.subcategory,
                    art_cls.content_type,
                    int(outlet.tier),
                    float(art_cls.confidence),
                )
            )
            if art_cls.confidence > max_cls_conf:
                max_cls_conf = art_cls.confidence
            if art_cls.is_travel_alert:
                any_travel = True

        if cls_votes:
            c_cat, c_sub, c_ct = resolve_cluster_classification(cls_votes)
            matched_cluster.category = c_cat
            matched_cluster.subcategory = c_sub
            matched_cluster.content_type = c_ct
        matched_cluster.is_travel_alert = any_travel

        # Re-check whether multi-district coverage generalizes localized cluster to National
        all_mentions: list[str] = []
        for art, _ in originals:
            if art.extracted_district_ids:
                all_mentions.extend(art.extracted_district_ids)

        if _should_generalize_cluster_to_national(matched_cluster, all_mentions):
            matched_cluster.location_precision = "National"
            matched_cluster.district_id = None
            matched_cluster.upazila_id = None
            matched_cluster.resolved_landmark = None
            matched_cluster.geom = None
            matched_cluster.locality_name_en = None
            matched_cluster.locality_name_bn = None
        else:
            _upgrade_cluster_location(matched_cluster, geo_res)

        await session.flush()

        def _verify_on_join(synth: SummarySynthesisResult) -> None:
            apply_llm_low_confidence_verification(
                matched_cluster,
                synth,
                gazetteer=gazetteer,
                cls_confidence=max_cls_conf,
                ambiguous_upazilas=geo_res.ambiguous_upazilas,
                language=article.language,
            )

        await apply_cluster_summary_and_emit(
            session,
            matched_cluster,
            trigger_article_ids=[article.id],
            previous_event_time=prev_event_time,
            previous_location_precision=prev_precision,
            previous_district_id=prev_district_id,
            on_synthesis=_verify_on_join,
        )
        return

    parent_cluster_id: UUID | None = await find_parent_cluster(
        session, vec, article.published_time, geo_res.district_id
    )
    new_cluster = NewsCluster(
        parent_cluster_id=parent_cluster_id,
        district_id=geo_res.district_id,
        upazila_id=geo_res.upazila_id,
        locality_name_en=geo_res.locality_name_en,
        locality_name_bn=geo_res.locality_name_bn,
        location_precision=geo_res.location_precision,
        resolved_landmark=geo_res.resolved_landmark,
        geom=_point_wkt(geo_res.coordinates),
        category=cls_res.category,
        subcategory=cls_res.subcategory,
        content_type=cls_res.content_type,
        is_travel_alert=cls_res.is_travel_alert,
        event_time=time_res.event_time,
        event_time_confidence=time_res.confidence,
        event_time_evidence=time_res.evidence,
        published_time=article.published_time,
        last_article_time=article.published_time,
        headline_en=article.title,
        headline_bn=article.title,
        summary_en="",
        summary_bn="",
        trust_score=Decimal("0.0"),
        source_tier_breakdown={},
        fact_attributions=[],
        centroid_embedding=vec,
        is_seeded_mock=False,
        current_revision_no=1,
    )
    session.add(new_cluster)
    await session.flush()

    article.cluster_id = new_cluster.id
    article.pipeline_status = "completed"
    await session.flush()

    def _verify_on_create(synth: SummarySynthesisResult) -> None:
        apply_llm_low_confidence_verification(
            new_cluster,
            synth,
            gazetteer=gazetteer,
            cls_confidence=cls_res.confidence,
            ambiguous_upazilas=geo_res.ambiguous_upazilas,
            language=article.language,
        )

    await apply_cluster_summary_and_emit(
        session,
        new_cluster,
        trigger_article_ids=[article.id],
        on_synthesis=_verify_on_create,
    )


async def run_pipeline_once(
    *,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
    embedder: EmbedderProtocol | None = None,
    ner: LocationNerProtocol | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> dict[str, int]:
    """Execute one full ingest -> dedup/classify -> batch-embed -> cluster -> summarize pass."""
    stats = {"ingested": 0, "processed": 0, "failed": 0}
    active_embedder: EmbedderProtocol = embedder or BgeM3Embedder()
    active_ner: LocationNerProtocol = ner if ner is not None else LazyTransformerLocationNer()
    active_emb_cls = (
        emb_classifier
        if emb_classifier is not None
        else (
            EmbeddingCategoryClassifier.load_default()
            if isinstance(active_embedder, BgeM3Embedder)
            else None
        )
    )

    async with AsyncSessionLocal() as session:
        try:
            new_ids = await poll_due_outlets(
                session,
                force_all=force_all,
                max_articles_per_outlet=max_articles_per_outlet,
                target_date=target_date,
            )
            stats["ingested"] = len(new_ids)
            await session.commit()
        except Exception:
            await session.rollback()
            logger.exception("Feed polling pass failed; continuing to pending articles.")

    async with AsyncSessionLocal() as session:
        gazetteer = await GeoGazetteer.from_db(session)
        pending_stmt = (
            select(NewsArticle, Outlet.tier)
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .where(NewsArticle.pipeline_status.in_(("ingested", "embedded")))
            .order_by(
                NewsArticle.published_time.asc(),
                Outlet.tier.asc(),
                NewsArticle.id.asc(),
            )
        )
        pending_rows = list((await session.execute(pending_stmt)).all())
        pending_ids = [art.id for art, _ in pending_rows]
        tier_by_id = {art.id: int(tier) for art, tier in pending_rows}

        # §6: Build one MinHashLSH index over the prior 48h and run wire-dedup + classification
        # BEFORE batch bge-m3 encoding so wire duplicates & non-news skip expensive embeddings.
        lsh_index = WireDedupIndex()
        pre_cls_by_id: dict[UUID, ClassificationResult] = {}
        pre_dup_of_by_id: dict[UUID, UUID] = {}
        vec_by_id: dict[UUID, list[float]] = {}

        if pending_rows:
            earliest_pub = min(art.published_time for art, _ in pending_rows)
            cutoff = earliest_pub - timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)

            # Pre-load ONLY already-completed originals so unprocessed pending rows cannot
            # shadow an already-completed original with a later timestamp.
            completed_stmt = (
                select(
                    NewsArticle.id,
                    NewsArticle.minhash_sig,
                    NewsArticle.published_time,
                    Outlet.tier,
                )
                .join(Outlet, NewsArticle.outlet_id == Outlet.id)
                .where(
                    NewsArticle.is_wire_duplicate.is_(False),
                    NewsArticle.pipeline_status == "completed",
                    NewsArticle.published_time >= cutoff,
                )
                .order_by(NewsArticle.published_time.asc(), Outlet.tier.asc())
            )
            for cand_id, cand_sig, cand_pub, cand_tier in (
                await session.execute(completed_stmt)
            ).all():
                lsh_index.add_article(cand_id, cand_sig, cand_pub, int(cand_tier))

            to_encode: list[tuple[UUID, str, str]] = []

            for art, outlet_tier in pending_rows:
                cls_res = await asyncio.to_thread(
                    classify_article,
                    art.title,
                    art.body,
                    url=art.url,
                    rss_categories=art.rss_categories,
                    outlet_id=art.outlet_id,
                )
                pre_cls_by_id[art.id] = cls_res

                dup_of_id = await check_wire_duplicate(session, art, lsh_index=lsh_index)
                if dup_of_id is not None:
                    while dup_of_id in pre_dup_of_by_id:
                        dup_of_id = pre_dup_of_by_id[dup_of_id]
                    pre_dup_of_by_id[art.id] = dup_of_id
                    continue

                lsh_index.add_article(
                    art.id, art.minhash_sig, art.published_time, int(outlet_tier)
                )
                if cls_res.content_type == "news" and art.dense_embedding is None:
                    to_encode.append((art.id, art.title_norm, art.body_norm))

            # Pre-compute dense embeddings in batches of 32 for eligible original news only
            to_encode.sort(key=lambda row: len(row[1]) + min(len(row[2]), 1200))
            if to_encode:
                logger.info("Batch-encoding %d original news articles...", len(to_encode))
            for start in range(0, len(to_encode), 32):
                chunk = to_encode[start : start + 32]
                texts = [build_embedding_text(row[1], row[2]) for row in chunk]
                encoded = await asyncio.to_thread(active_embedder.encode, texts)
                for row, vec in zip(chunk, encoded, strict=True):
                    vec_by_id[row[0]] = [float(x) for x in vec]
            if to_encode:
                logger.info("Batch encoding complete.")

        total_pending = len(pending_ids)
        for idx, article_id in enumerate(pending_ids, start=1):
            article = await session.get(NewsArticle, article_id)
            if article is None or article.pipeline_status == "completed":
                continue
            try:
                async with session.begin_nested():
                    await _process_single_article(
                        session,
                        article,
                        gazetteer,
                        active_embedder,
                        precomputed_vec=vec_by_id.get(article_id),
                        precomputed_cls=pre_cls_by_id.get(article_id),
                        precomputed_dup_of_id=pre_dup_of_by_id.get(article_id),
                        skip_dup_check=True,
                        lsh_index=lsh_index,
                        ner=active_ner,
                        outlet_tier=tier_by_id.get(article_id),
                        emb_classifier=active_emb_cls,
                    )
                await session.commit()
                stats["processed"] += 1
                if idx % 50 == 0 or idx == total_pending:
                    logger.info("Processed %d/%d pending articles...", idx, total_pending)
            except Exception as exc:
                await session.rollback()
                logger.exception("Failed processing article %s: %s", article_id, exc)
                async with AsyncSessionLocal() as err_session:
                    failed_row = await err_session.get(NewsArticle, article_id)
                    if failed_row is not None:
                        failed_row.pipeline_status = "failed"
                        await err_session.commit()
                stats["failed"] += 1

    logger.info("Worker pass complete: %s", stats)
    return stats


async def run_daemon(interval_minutes: int = 5) -> None:
    """Run continuous APScheduler worker loop until SIGINT/SIGTERM."""
    shared_embedder = BgeM3Embedder()
    shared_ner = LazyTransformerLocationNer()
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        run_pipeline_once,
        "interval",
        minutes=interval_minutes,
        id="news_pipeline_tick",
        max_instances=1,
        coalesce=True,
        kwargs={
            "force_all": False,
            "max_articles_per_outlet": 10,
            "embedder": shared_embedder,
            "ner": shared_ner,
        },
    )
    scheduler.start()
    logger.info("Worker scheduler started (interval=%dm).", interval_minutes)

    # Run an immediate initial pass on startup
    await run_pipeline_once(
        force_all=False,
        max_articles_per_outlet=10,
        embedder=shared_embedder,
        ner=shared_ner,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await stop_event.wait()
    scheduler.shutdown(wait=False)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aparajeyo News Intelligence ingestion & NLP worker"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single full pipeline pass across due/all outlets and exit.",
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=5,
        help="Daemon polling interval in minutes (default: 5).",
    )
    parser.add_argument(
        "--max-articles",
        type=int,
        default=10,
        help="Maximum articles to fetch per outlet per pass (default: 10).",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Optional Asia/Dhaka BST date (YYYY-MM-DD) to scrape across all outlets.",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> None:
    target_date = date.fromisoformat(args.date) if args.date else None
    try:
        if args.once:
            await run_pipeline_once(
                force_all=True,
                max_articles_per_outlet=args.max_articles,
                target_date=target_date,
            )
        else:
            await run_daemon(interval_minutes=args.interval_minutes)
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for `python -m app.worker`."""
    args = _parse_args(argv)
    asyncio.run(_async_main(args))


if __name__ == "__main__":
    main()
