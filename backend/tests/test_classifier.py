"""Unit tests for bilingual category, content-type, embedding, and cluster classification."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from app.pipeline.classifier import (
    _CATEGORY_INDEX,
    _CATEGORY_KEYWORDS,
    _TOKEN_STREAM_RE,
    _TRAVEL_ALERT_PATTERNS,
    CONTENT_TYPES,
    NEWS_CATEGORIES,
    ClassificationResult,
    EmbeddingCategoryClassifier,
    _score_index_tokens,
    classify_article,
    classify_from_url_and_sections,
    detect_content_type,
    detect_travel_alert,
    fuse_lexical_and_embedding,
    resolve_cluster_classification,
)
from app.pipeline.normalize import normalize_bangla


class TestB3BanglaTokenizationAndSuffixes:
    """B3: eliminate Bangla substring false positives and double-counting."""

    @pytest.mark.parametrize(
        "word",
        ["বিশ্বাস", "বিশ্বাসে", "বাসিন্দা", "বাসিন্দাদের", "বাসা", "বাসায়"],
    )
    def test_bas_does_not_match_unrelated_bangla_words(self, word: str) -> None:
        """'বাস' must not match বিশ্বাস, বাসিন্দা, or বাসা."""
        res = classify_article(f"এলাকার {word} নিয়ে আলোচনা", f"স্থানীয় {word} জানিয়েছে।")
        assert res.category != "transport"

    @pytest.mark.parametrize(
        "inflected",
        ["বাস", "বাসে", "বাসের", "বাসগুলোতে", "বাসগুলোর"],
    )
    def test_bas_matches_exact_and_suffix_inflected_stems(self, inflected: str) -> None:
        """Whole-stem matching accepts Bangla case/plural suffixes on 'বাস'."""
        res = classify_article(f"{inflected} যাতায়াতে সমস্যা", f"সকালে {inflected} ভাঙচুর হয়।")
        assert res.category == "transport"
        assert res.confidence > 0.0

    def test_shikkha_and_shikkharthi_do_not_double_count(self) -> None:
        """'শিক্ষার্থী' alone must count once, not once for শিক্ষা + once for শিক্ষার্থী."""
        tokens_single = _TOKEN_STREAM_RE.findall(normalize_bangla("শিক্ষার্থী").lower())
        assert _score_index_tokens(tokens_single, _CATEGORY_INDEX).get("education") == 1

        tokens_both = _TOKEN_STREAM_RE.findall(normalize_bangla("শিক্ষা ও শিক্ষার্থী").lower())
        assert _score_index_tokens(tokens_both, _CATEGORY_INDEX).get("education") == 2

        # Single title hit 'শিক্ষার্থী' (2.5) vs title 'পুলিশ' (2.5) + body 'মামলা' (1.0) = 3.5.
        # Under old substring matching, শিক্ষা + শিক্ষার্থী double-counted to 5.0 and beat crime.
        res_tie_guard = classify_article(
            "শিক্ষার্থী নিখোঁজ: পুলিশ তৎপর",
            "এ ঘটনায় থানায় মামলা হয়েছে।",
        )
        assert res_tie_guard.category == "crime"

    def test_suffix_stripping_for_ye_and_er_stems(self) -> None:
        """'বিদ্যালয়ে' strips 'ে' to 'বিদ্যালয়' and 'বাংলাদেশ ব্যাংকের' matches economy phrase."""
        edu = classify_article("বিদ্যালয়ে নতুন ক্লাস শুরু", "সকালে অনুষ্ঠান হয়।")
        assert edu.category == "education"

        econ = classify_article("বাংলাদেশ ব্যাংকের নতুন নির্দেশনা", "বিজ্ঞপ্তি প্রকাশ।")
        assert econ.category == "economy"

    def test_bangla_multiword_phrase_boundary_and_inflection(self) -> None:
        """Multi-word Bangla phrases match with trailing suffix but not across punctuation."""
        inflected = classify_article("সড়ক দুর্ঘটনায় আহত ৩", "বিস্তারিত আসছে।")
        assert inflected.category == "transport"

        # Punctuation barrier prevents 'পানি। সংকট' from matching 'পানি সংকট'.
        separated = classify_article("নদীর পানি। সংকট কাটেনি", "কোনো নতুন তথ্য নেই।")
        assert separated.category == "other"

    def test_ascii_word_boundaries_preserved(self) -> None:
        """English keywords match only on whole word boundaries."""
        no_match = classify_article(
            "Suburb business relaunched today",
            "Residents discussed local plans.",
        )
        assert no_match.category != "transport"

        phrase_punct = classify_article("Metro, rail talks", "Nothing happened yet.")
        assert phrase_punct.category == "transport"  # 'metro' single-word still matches

        # 'water' and 'crisis' separated by period should not match 'water crisis'
        water_sep = classify_article("Clean water. Crisis averted", "No issues reported.")
        assert water_sep.category == "other"


class TestB4UnicodeNormalizationAtImport:
    """B4: normalize all keywords and travel-alert patterns at import time."""

    def test_fog_travel_alert_matches_precomposed_and_decomposed(self) -> None:
        """Dense fog in both decomposed and precomposed nukta forms triggers travel alert."""
        decomposed_fog = "ঘন কু\u09af\u09bcাশার কারণে ফেরি চলাচল ব্যাহত"
        precomposed_fog = "ঘন কু\u09dfাশায় মহাসড়কে দৃশ্যমানতা কমে গেছে"

        assert detect_travel_alert(decomposed_fog, "") is True
        assert detect_travel_alert(precomposed_fog, "") is True

    def test_travel_alert_patterns_and_keywords_are_normalized_and_deduped(self) -> None:
        """All compiled patterns and category keywords match normalize_bangla output."""
        for pat in _TRAVEL_ALERT_PATTERNS:
            assert pat.pattern == normalize_bangla(pat.pattern)

        for cat, keywords in _CATEGORY_KEYWORDS.items():
            assert len(keywords) == len(set(keywords)), f"Duplicate normalized keywords in {cat}"
            for kw in keywords:
                assert kw == normalize_bangla(kw).lower()

    def test_zwj_rab_and_nukta_variants_match(self) -> None:
        """'র‍্যাব' (with ZWJ) and decomposed nukta words match normalized text."""
        res_rab = classify_article("র‍্যাব অভিযানে ৩ জন আটক", "র‍্যাব সদস্যরা অংশ নেয়।")
        assert res_rab.category == "crime"

        res_cyclone = classify_article("ঘূর্ণিঝ\u09a1\u09bcের শঙ্কা", "উপকূলে সতর্কতা জারি।")
        assert res_cyclone.category == "weather_disaster"

    def test_travel_alert_no_false_positive_on_obhijan_bondho(self) -> None:
        """'অভিযান বন্ধ' must not match 'যান বন্ধ' travel-alert pattern."""
        assert detect_travel_alert("উদ্ধার অভিযান বন্ধ ঘোষণা", "সন্ধ্যায় কার্যক্রম স্থগিত।") is False


class TestUrlAndRssSectionClassification:
    """§4.1: URL path and RSS section mapping for major BD outlets."""

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://www.prothomalo.com/politics/abc123def", ("politics", None, "news")),
            (
                "https://www.thedailystar.net/business/economy/news/gdp-growth-12345",
                ("economy", "business", "news"),
            ),
            (
                "https://www.tbsnews.net/economy/banking/central-bank-123",
                ("economy", "business", "news"),
            ),
            ("https://www.tbsnews.net/economy/inflation-report-123", ("economy", None, "news")),
            (
                "https://www.thedailystar.net/opinion/editorial/news/fix-roads-999",
                (None, "opinion", "editorial"),
            ),
            ("https://www.prothomalo.com/opinion/column/xyz123", (None, "opinion", "opinion")),
            (
                "https://www.tbsnews.net/thoughts/future-of-exports-123",
                (None, "opinion", "opinion"),
            ),
            (
                "https://www.prothomalo.com/sports/cricket/tigers-win-123",
                ("other", "sports", "news"),
            ),
            (
                "https://www.dhakatribune.com/showtime/345678/new-film",
                ("other", "entertainment", "news"),
            ),
            (
                "https://www.prothomalo.com/world/europe/summit-123",
                ("other", "international", "news"),
            ),
            ("https://www.jugantor.com/international/987654", ("other", "international", "news")),
            (
                "https://www.thedailystar.net/tech-startup/news/ai-launch-123",
                ("other", "technology", "news"),
            ),
            ("https://www.prothomalo.com/technology/abc123", ("other", "technology", "news")),
            (
                "https://www.tbsnews.net/bangladesh/health/dengue-cases-123",
                ("health", None, "news"),
            ),
            (
                "https://www.tbsnews.net/bangladesh/education/hsc-results-123",
                ("education", None, "news"),
            ),
            ("https://www.prothomalo.com/bangladesh/crime/robbery-123", ("crime", None, "news")),
            ("https://www.jugantor.com/accident/812345", ("transport", None, "news")),
            ("https://www.dhakapost.com/weather/456789", ("weather_disaster", None, "news")),
            (
                "https://www.prothomalo.com/bangladesh/district/bus-economy-sports-headline-123",
                (None, None, "news"),
            ),
            (
                "https://news.google.com/rss/articles/CBMiSWh0dHBzOi8vd3d3LnByb3Rob21hbG8uY29t",
                (None, None, "news"),
            ),
        ],
    )
    def test_url_section_mapping(
        self, url: str, expected: tuple[str | None, str | None, str]
    ) -> None:
        """Major BD outlet URL paths resolve to expected (category, subcategory, content_type)."""
        assert classify_from_url_and_sections(url) == expected

    def test_rss_category_mapping_bilingual(self) -> None:
        """RSS category tags work in both Bangla and English, including composite paths."""
        assert classify_from_url_and_sections(None, ["স্বাস্থ্য"]) == ("health", None, "news")
        assert classify_from_url_and_sections(None, ["মতামত"]) == (None, "opinion", "opinion")
        assert classify_from_url_and_sections(None, ["সম্পাদকীয়"]) == (
            None,
            "opinion",
            "editorial",
        )
        assert classify_from_url_and_sections(None, ["Bangladesh / Politics"]) == (
            "politics",
            None,
            "news",
        )
        assert classify_from_url_and_sections(None, ["Sports", "Cricket"]) == (
            "other",
            "sports",
            "news",
        )

    def test_url_section_prevents_keyword_misclassification(self) -> None:
        """Sports URL prevents stray 'bus' or 'rally' keywords from hijacking category."""
        res = classify_article(
            "Team bus arrives late before thrilling rally in final",
            "The squad faced traffic on the way to the stadium.",
            url="https://www.thedailystar.net/sports/cricket/news/team-bus-arrives-12345",
        )
        assert res.category == "other"
        assert res.subcategory == "sports"
        assert res.content_type == "news"
        assert res.source == "url_section"
        assert res.confidence >= 0.85


class TestContentTypeSubcategoryAndCompat:
    """§4.2 & §4.3: content_type detection, subcategory, and 2-arg backward compatibility."""

    @pytest.mark.parametrize(
        ("title", "body", "expected_ct"),
        [
            ("মতামত: দেশের অর্থনীতির চ্যালেঞ্জ", "বিস্তারিত আলোচনা।", "opinion"),
            ("সম্পাদকীয়: সড়ক নিরাপত্তা নিশ্চিত করুন", "প্রতিদিন দুর্ঘটনা বাড়ছে।", "editorial"),
            ("উপসম্পাদকীয়: শিক্ষাব্যবস্থার সংস্কার", "নতুন নীতিমালা দরকার।", "editorial"),
            ("কলাম: রাজধানীর যানজট", "নাগরিক ভোগান্তি চরমে।", "opinion"),
            ("ঢাকার পরিবেশ সংকট", "লেখক: ঢাকা বিশ্ববিদ্যালয়ের অধ্যাপক।", "opinion"),
            ("Opinion: Why export diversification matters", "Bangladesh needs reforms.", "opinion"),
            ("Editorial: Curb inflation urgently", "Prices keep climbing.", "editorial"),
            (
                "Reforming the banking sector",
                "The writer is an economist and policy researcher based in Dhaka.",
                "opinion",
            ),
            (
                "Analysis: What the monetary policy signals",
                "Central bank kept rates steady.",
                "analysis",
            ),
            (
                "Feature: Life along the Jamuna char lands",
                "Families adapt every monsoon.",
                "feature",
            ),
            (
                "বাজেট নিয়ে জনগণের মতামত জানতে চেয়েছে মন্ত্রণালয়",
                "অর্থ মন্ত্রণালয় এক বিজ্ঞপ্তিতে জানিয়েছে।",
                "news",
            ),
        ],
    )
    def test_content_type_text_detection(self, title: str, body: str, expected_ct: str) -> None:
        """Byline and title markers detect opinion/editorial/feature/analysis cleanly."""
        assert detect_content_type(title, body) == expected_ct
        res = classify_article(title, body)
        assert res.content_type == expected_ct
        assert res.category in NEWS_CATEGORIES
        assert res.content_type in CONTENT_TYPES

    def test_opinion_preserves_inferred_topic_category(self) -> None:
        """Opinion pieces still infer topic category while tagging content_type='opinion'."""
        res = classify_article(
            "Opinion: Inflation and central bank monetary policy",
            "The writer is an economist analyzing Bangladesh Bank reserves.",
            url="https://www.thedailystar.net/opinion/views/news/inflation-policy-123",
        )
        assert res.category == "economy"
        assert res.content_type == "opinion"
        assert res.subcategory == "opinion"

    def test_keyword_subcategory_when_no_core_category_matches(self) -> None:
        """Unmatched core-category articles still detect display-only subcategory."""
        res = classify_article(
            "Bangladesh win cricket thriller by 5 wickets",
            "The batsman scored a century in the tournament.",
        )
        assert res.category == "other"
        assert res.subcategory == "sports"
        assert res.content_type == "news"

    def test_backward_compatibility_two_arg_and_dataclass_defaults(self) -> None:
        """2-arg classify_article and 2-field ClassificationResult remain backward-compatible."""
        legacy = ClassificationResult(category="transport", is_travel_alert=True)
        assert legacy.category == "transport"
        assert legacy.is_travel_alert is True
        assert legacy.subcategory is None
        assert legacy.content_type == "news"
        assert legacy.confidence == 0.0
        assert legacy.source == "keywords"

        res = classify_article("যমুনা সেতুতে ১৪ কিলোমিটার যানজট", "সকালে ট্রাক বিকল হওয়ায় যানজট।")
        assert res.category == "transport"
        assert res.is_travel_alert is True


class TestEmbeddingCategoryClassifier:
    """§4.4: numpy-only L2-normalized ridge classifier over 1024-dim embeddings."""

    def test_fit_and_predict_1024_dim_dual_path(self) -> None:
        """N < D dual solver fits and predicts 1024-dim embeddings accurately."""
        rng = np.random.default_rng(42)
        dim = 1024
        cats = ("transport", "economy", "politics", "health")

        prototypes = {c: rng.normal(size=dim) for c in cats}
        vectors = []
        labels = []
        for cat in cats:
            for _ in range(12):
                vectors.append(prototypes[cat] + 0.15 * rng.normal(size=dim))
                labels.append(cat)

        clf = EmbeddingCategoryClassifier(alpha=1.0).fit(vectors, labels)
        assert clf.is_fitted is True

        for cat in cats:
            query = prototypes[cat] + 0.1 * rng.normal(size=dim)
            pred_label, conf = clf.predict(query)
            assert pred_label == cat
            assert 0.5 < conf <= 1.0

    def test_fit_and_predict_primal_path_and_class_imbalance(self) -> None:
        """N >= D primal solver with heavy class imbalance does not drown minority classes."""
        rng = np.random.default_rng(7)
        dim = 16
        proto_major = np.zeros(dim)
        proto_major[0] = 1.0
        proto_minor = np.zeros(dim)
        proto_minor[1] = 1.0

        vectors = [proto_major + 0.05 * rng.normal(size=dim) for _ in range(40)] + [
            proto_minor + 0.05 * rng.normal(size=dim) for _ in range(4)
        ]
        labels = ["politics"] * 40 + ["civic"] * 4

        clf = EmbeddingCategoryClassifier(alpha=0.5).fit(vectors, labels)
        pred_minor, conf_minor = clf.predict(proto_minor)
        assert pred_minor == "civic"
        assert conf_minor > 0.7

        pred_major, conf_major = clf.predict(proto_major)
        assert pred_major == "politics"
        assert conf_major > 0.7

    def test_edge_cases_unfitted_zero_vector_and_dim_mismatch(self) -> None:
        """Unfitted predict raises RuntimeError; zero vector returns ('other', 0.0)."""
        clf = EmbeddingCategoryClassifier()
        assert clf.is_fitted is False
        with pytest.raises(RuntimeError):
            clf.predict(np.ones(8))

        clf.fit(np.eye(3, 8), ["transport", "crime", "health"])
        assert clf.predict(np.zeros(8)) == ("other", 0.0)

        with pytest.raises(ValueError):
            clf.predict(np.ones(4))

    def test_save_load_roundtrip_with_bias_and_fusion(self, tmp_path: Path) -> None:
        """Saved .npz classifier preserves weights, bias, thresholds, and fuses with lexical."""
        rng = np.random.default_rng(11)
        dim = 16
        proto = np.eye(3, dim)
        vecs = np.vstack([proto[i % 3] + 0.05 * rng.normal(size=dim) for i in range(18)])
        labels = [("politics", "crime", "economy")[i % 3] for i in range(18)]

        clf = EmbeddingCategoryClassifier(
            alpha=2.0,
            temperature=0.15,
            sample_weight_mode="sqrt",
            include_bias=True,
            min_emb_conf=0.45,
            override_high_lex_conf=0.72,
        ).fit(vecs, labels)

        model_path = tmp_path / "clf.npz"
        clf.save(model_path)
        loaded = EmbeddingCategoryClassifier.load(model_path)

        assert loaded.include_bias is True
        assert loaded.sample_weight_mode == "sqrt"
        assert loaded.min_emb_conf == pytest.approx(0.45)
        assert loaded.override_high_lex_conf == pytest.approx(0.72)
        assert loaded.predict(proto[0]) == clf.predict(proto[0])

        # Lexical 'other' upgrades cleanly via embedding
        lex_other = ClassificationResult("other", False, None, "news", 0.0, "default")
        fused = fuse_lexical_and_embedding(lex_other, loaded.predict_proba(proto[1]))
        assert fused.category == "crime"
        assert fused.source == "embedding"

        # High-confidence URL section stays authoritative
        lex_url = ClassificationResult("other", False, "sports", "news", 0.92, "url_section")
        fused_url = fuse_lexical_and_embedding(lex_url, loaded.predict_proba(proto[1]))
        assert fused_url.category == "other"
        assert fused_url.subcategory == "sports"


class TestResolveClusterClassification:
    """Equal-weight confidence majority vote for cluster classification."""

    def test_empty_votes_defaults(self) -> None:
        assert resolve_cluster_classification([]) == ("other", None, "news")

    def test_high_conf_url_section_outvotes_low_conf_keywords(self) -> None:
        votes = [
            ("politics", None, "news", 0.92),
            ("crime", None, "news", 0.45),
        ]
        assert resolve_cluster_classification(votes) == ("politics", None, "news")

    def test_two_moderate_articles_outvote_one_low_conf_article(self) -> None:
        votes = [
            ("politics", None, "news", 0.40),
            ("economy", "business", "news", 0.75),
            ("economy", "business", "news", 0.70),
        ]
        assert resolve_cluster_classification(votes) == ("economy", "business", "news")

    def test_equal_weight_majority_independent_of_outlet_prestige(self) -> None:
        """Two equal-confidence district articles outvote one single article cleanly."""
        votes = [
            ("politics", None, "news", 0.80),
            ("economy", "business", "news", 0.75),
            ("economy", "business", "news", 0.75),
        ]
        assert resolve_cluster_classification(votes) == ("economy", "business", "news")

    def test_b5_snippet_fallback_overridden_by_confident_joiner(self) -> None:
        """Snippet-only first article ('other', conf=0.0) is overridden when full article joins."""
        votes = [
            ("other", None, "news", 0.0),
            ("transport", None, "news", 0.72),
        ]
        assert resolve_cluster_classification(votes) == ("transport", None, "news")

    def test_subcategory_isolated_to_winning_category(self) -> None:
        """A losing vote's subcategory ('sports') must not attach to winning 'politics' cluster."""
        votes = [
            ("politics", None, "news", 0.92),
            ("politics", None, "news", 0.80),
            ("other", "sports", "news", 0.50),
        ]
        assert resolve_cluster_classification(votes) == ("politics", None, "news")

    def test_opinion_content_type_vote(self) -> None:
        votes = [
            ("economy", "opinion", "opinion", 0.85),
            ("economy", "opinion", "opinion", 0.80),
            ("economy", None, "news", 0.50),
        ]
        assert resolve_cluster_classification(votes) == ("economy", "opinion", "opinion")


class TestRealDataCalibration:
    """Real-data calibration regression tests for keyword collisions and content_type."""

    def test_airport_gold_seizure_is_crime_not_transport(self) -> None:
        res_bn = classify_article(
            "বিমানবন্দরে ফ্লাইটের ওয়াশরুম থেকে প্রায় ১০ কোটি টাকার স্বর্ণ উদ্ধার",
            "শুল্ক গোয়েন্দারা অভিযান চালিয়ে স্বর্ণ উদ্ধার করেন।",
        )
        assert res_bn.category == "crime"

        res_en = classify_article(
            "Customs seize 47 gold bars at Dhaka airport",
            "Airport customs officers seized smuggled gold bars from a flight.",
        )
        assert res_en.category == "crime"

    def test_fire_and_gas_revenue_avoid_venue_collisions(self) -> None:
        res_fire = classify_article(
            "সিলেটে শপিংমলে আগুন: বুশরা সংকটাপন্ন",
            "অগ্নিকাণ্ডে দগ্ধ রোগীকে মেডিকেল কলেজ হাসপাতালে চিকিৎসা দেওয়া হচ্ছে।",
        )
        assert res_fire.category == "weather_disaster"

        res_gas = classify_article(
            "সিলেট গ্যাস ফিল্ডসের আয় ২৭২৫ কোটি, সরকারি কোষাগারে জমা ৯০৬ কোটি",
            "চলতি অর্থবছরে গ্যাস ফিল্ড কোম্পানিটি মুনাফা অর্জন করেছে।",
        )
        assert res_gas.category == "economy"

    def test_expanded_politics_and_content_types(self) -> None:
        res_pol = classify_article(
            "BD, India discuss border management, pillar maintenance",
            "BGB and BSF officials held bilateral border talks.",
        )
        assert res_pol.category == "politics"

        res_analysis = classify_article(
            "শেখ হাসিনার ফেরার ঘোষণা ঘিরে বাংলাদেশ-ভারত সীমান্তে কী পরিস্থিতি?",
            "- পড়ার সময়: ৬ মিনিট\nসীমান্ত পরিস্থিতি নিয়ে বিস্তারিত বিশ্লেষণ।",
        )
        assert res_analysis.content_type == "analysis"

        res_feature = classify_article(
            "আরব দুনিয়ায় এআই যেভাবে ধর্মীয় দিকনির্দেশনায় ব্যবহার করা হচ্ছে",
            "- পড়ার সময়: ৬ মিনিট\nবিস্তারিত ফিচার প্রতিবেদন।",
        )
        assert res_feature.content_type == "feature"

        res_ed = classify_article(
            "Govt must mend landslide preparedness gaps",
            "Stronger early warning systems are urgently needed.",
        )
        assert res_ed.content_type == "editorial"

    def test_batch2_classifier_regressions(self) -> None:
        """Verify gold-price economy, /world/ keyword override, cocktail arson, & feature URLs."""
        res_gold = classify_article(
            "সকালে বাড়িয়ে দুপুরে সোনার দাম কমালো বাজুস",
            "বাজুস জানায় ভরিপ্রতি স্বর্ণের দাম কমানো হয়েছে।",
        )
        assert res_gold.category == "economy"

        res_world_crime = classify_article(
            "At least 62 killed in Indonesia's Papua riots since Tuesday, police say",
            "Security forces clashed with rioters after violent attacks.",
            url="https://bdnews24.com/world/south-east-asia/nypcwbsesy",
        )
        assert res_world_crime.category == "crime"

        res_bus_arson = classify_article(
            "Parked bus set ablaze in Rajbari’s Goalanda",
            "Miscreants torched the parked bus at night before fleeing.",
        )
        assert res_bus_arson.category == "crime"

        res_photo = classify_article(
            "একঝলক (৪ ডিসেম্বর ২০২৬)",
            "দিনের সেরা ছবির সংকলন।",
            url="https://www.prothomalo.com/photo/glimpse/mg1d37iu5d",
        )
        assert res_photo.content_type == "feature"

    def test_feature_sections_and_slugless_entertainment_keywords(self) -> None:
        """Poems/comics/journey sections map to feature; slugless entertainment hits subcat."""
        assert (
            classify_from_url_and_sections(
                "https://www.prothomalo.com/onnoalo/poem/is1wx52bok",
                ["অন্য আলো", "কবিতা", "poem"],
                outlet_id="prothom-alo",
            )
            == (None, None, "feature")
        )
        assert (
            classify_from_url_and_sections(
                "https://www.kishoralo.com/comics/b52rdtlna9",
                ["আরও কিআ", "কমিকস কিআ", "কমিকস", "comics"],
            )
            == (None, None, "feature")
        )
        assert (
            classify_from_url_and_sections(
                "https://www.banglatribune.com/journey/986274/cambodia-temple",
            )
            == (None, None, "feature")
        )
        assert (
            classify_from_url_and_sections(
                "https://www.banglatribune.com/journey/986274/cambodia-temple",
                ["জার্নি", "ভ্রমণ", "কম্বোডিয়া", "ইতিহাস", "ঐতিহ্য"],
            )
            == ("other", "travel", "news")
        )

        res_hp = classify_article(
            "HBO unveils final trailer for Harry Potter series",
            "HBO has released the final trailer for the upcoming series.",
            url="https://observerbd.com/news/612218",
        )
        assert res_hp.category == "other"
        assert res_hp.subcategory == "entertainment"

        res_sk = classify_article(
            "Salman Khan films removes ‘Madirapan’ song from Maatrubhumi",
            "The production banner announced the removal of the music video.",
            url="https://observerbd.com/news/612222",
        )
        assert res_sk.category == "other"
        assert res_sk.subcategory == "entertainment"

        res_bn_ent = classify_article(
            "নতুন ওয়েব সিরিজের ট্রেইলার প্রকাশ",
            "বলিউড ও হলিউড অভিনেতার সিনেমা নিয়ে আলোচনা।",
        )
        assert res_bn_ent.category == "other"
        assert res_bn_ent.subcategory == "entertainment"

        res_core_wins = classify_article(
            "সিনেমা হলে আগুন, দগ্ধ ৩",
            "ফায়ার সার্ভিস ঘটনাস্থলে পৌঁছে আগুন নিয়ন্ত্রণে আনে।",
        )
        assert res_core_wins.category == "weather_disaster"
        assert res_core_wins.subcategory is None


def test_classifier_token_parity_plurals_and_ridge_shield() -> None:
    """Verify punctuation token parity, EN plurals, BN suffixes, জরুরি, and ridge shields."""
    assert (
        classify_article("By-election protests erupt after five-year plan", "").category
        != "other"
    )
    assert classify_article("By-election date announced", "").category == "politics"
    assert classify_article("Cabinet clears five-year plan", "").category == "economy"
    assert classify_article("আ.লীগ নেতার সংবাদ সম্মেলন", "").category == "politics"
    assert classify_article("র‍্যাবের অভিযানে আটক ৩", "").category == "crime"

    # English plural / inflection stemming.
    assert classify_article("Students stage protests near university", "").category != "other"
    assert classify_article("Buses halted after clashes", "").category != "other"
    assert classify_article("Police probe armed robberies", "").category == "crime"

    # Missing Bangla suffixes: -কে, -দের, -টি, -টির, -গুলো.
    for word in ("বাসটি", "বাসটির", "বাসগুলো"):
        assert classify_article(f"{word} চলাচল বন্ধ", "").category == "transport"
    assert classify_article("শিক্ষার্থীদের দাবি মেনে নেওয়া হলো", "").category == "education"
    assert classify_article("রোগীকে হাসপাতালে নেওয়া হয়েছে", "").category == "health"

    # Trailing জরুরি on news breaks stays news (not editorial).
    assert detect_content_type("ঢাকায় ভূমিকম্প, উদ্ধারকাজ জরুরি", "বিস্তারিত আসছে।") == "news"
    assert (
        detect_content_type(
            "Govt must mend landslide preparedness gaps",
            "Stronger early warning systems are urgently needed.",
        )
        == "editorial"
    )

    # Ridge shield: travel, rss_section, sports title regex, and lex.confidence >= 0.70.
    lex = classify_article(
        "Dhaka to Cox's Bazar flight delayed",
        "",
        url="https://example.com/travel/1",
    )
    fused = fuse_lexical_and_embedding(lex, {"health": 0.90, "transport": 0.05}, min_emb_conf=0.38)
    assert fused.subcategory == "travel" and fused.category != "health"

    lex_rss = ClassificationResult(
        category="economy",
        is_travel_alert=False,
        subcategory="business",
        content_type="news",
        confidence=0.60,
        source="rss_section",
    )
    assert (
        fuse_lexical_and_embedding(lex_rss, {"crime": 0.95}, min_emb_conf=0.38).category
        == "economy"
    )

    lex_sports = classify_article("ক্রিকেট ম্যাচে বাংলাদেশের সহজ জয়", "")
    assert lex_sports.subcategory == "sports"
    assert lex_sports.source == "keywords"
    fused_sports = fuse_lexical_and_embedding(lex_sports, {"health": 0.95}, min_emb_conf=0.38)
    assert fused_sports.subcategory == "sports" and fused_sports.category == "other"

    lex_conf_70 = ClassificationResult(
        category="crime",
        is_travel_alert=False,
        subcategory=None,
        content_type="news",
        confidence=0.70,
        source="keywords",
    )
    fused_70 = fuse_lexical_and_embedding(
        lex_conf_70,
        {"health": 0.99},
        min_emb_conf=0.38,
        override_high_lex_conf=0.72,
    )
    assert fused_70.category == "crime"


@pytest.mark.asyncio
async def test_recompute_cluster_consensus_uses_persisted_article_cls_and_no_travel_ratchet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Consensus reads persisted article_category/subcategory/cls_confidence & drops ratchet."""
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from uuid import uuid4

    from app import worker

    now = datetime.now(UTC)

    def _forbid_classify(*_args, **_kwargs):
        raise AssertionError("classify_article should not run when article_category is persisted")

    monkeypatch.setattr(worker, "classify_article", _forbid_classify)

    cluster = SimpleNamespace(
        cluster_languages=[],
        mentioned_district_ids=[],
        event_time=now,
        event_time_confidence="high",
        event_time_evidence=None,
        category="other",
        subcategory=None,
        content_type="news",
        is_travel_alert=True,  # stale ratchet value
        location_precision="District-wide",
        district_id="BD3026",
        upazila_id=None,
        resolved_landmark=None,
        geom=None,
        locality_name_en=None,
        locality_name_bn=None,
    )
    outlet = SimpleNamespace(id="prothom-alo")
    art1 = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        language="bn",
        title="ঢাকায় পুলিশি অভিযান",
        body="",  # simulates >72h pruned body
        url="https://example.com/1",
        rss_categories=[],
        published_time=now,
        extracted_event_time=now,
        extracted_time_conf="high",
        extracted_event_time_evidence=None,
        extracted_district_ids=["BD3026"],
        primary_district_id="BD3026",
        content_type="news",
        article_category="crime",
        article_subcategory=None,
        article_cls_confidence=0.82,
        dense_embedding=None,
    )
    art2 = SimpleNamespace(
        id=uuid4(),
        outlet_id="daily-star",
        language="en",
        title="Dhaka police raid continues",
        body="",
        url="https://example.com/2",
        rss_categories=[],
        published_time=now,
        extracted_event_time=now,
        extracted_time_conf="high",
        extracted_event_time_evidence=None,
        extracted_district_ids=["BD3026"],
        primary_district_id="BD3026",
        content_type="news",
        article_category="crime",
        article_subcategory=None,
        article_cls_confidence=0.78,
        dense_embedding=None,
    )

    max_conf = await worker._recompute_cluster_consensus(cluster, [(art1, outlet), (art2, outlet)])
    assert cluster.category == "crime"
    assert cluster.is_travel_alert is False
    assert max_conf == pytest.approx(0.82)

    # 1 noisy travel alert in a 3-article cluster does not force is_travel_alert=True.
    art3_travel = SimpleNamespace(
        **{
            **art2.__dict__,
            "id": uuid4(),
            "title": "ঘন কুয়াশায় আরিচা ফেরি চলাচল বন্ধ",
        }
    )
    await worker._recompute_cluster_consensus(
        cluster, [(art1, outlet), (art2, outlet), (art3_travel, outlet)]
    )
    assert cluster.is_travel_alert is False
