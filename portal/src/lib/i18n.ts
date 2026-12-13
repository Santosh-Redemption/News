import type {
  AlertCategory,
  AlertSeverity,
  AlertUrgency,
} from "@/types/alerts";
import type {
  DevelopingEventStatus,
  DevelopingEventTier,
  EventTimeConfidence,
  LanguageCode,
  LocationPrecision,
  NewsCategory,
  OutletScope,
} from "@/types/contract";
import type {
  ClusterSortMode,
  ContentType,
  CoverageScopeFilter,
  FilterLanguage,
} from "@/types/trace";

export const SUPPORTED_LOCALES: readonly LanguageCode[] = ["bn", "en"] as const;

export function isSupportedLocale(value: string): value is LanguageCode {
  return value === "bn" || value === "en";
}

export const ALL_CATEGORIES: readonly NewsCategory[] = [
  "transport",
  "weather_disaster",
  "civic",
  "crime",
  "economy",
  "politics",
  "health",
  "education",
  "other",
] as const;

export const ALL_PRECISIONS: readonly LocationPrecision[] = [
  "Exact",
  "Upazila",
  "District-wide",
  "National",
] as const;

export const CATEGORY_LABELS: Record<NewsCategory, { bn: string; en: string }> = {
  transport: { bn: "পরিবহন ও সড়ক", en: "Transport" },
  politics: { bn: "রাজনীতি", en: "Politics" },
  economy: { bn: "অর্থনীতি ও বাণিজ্য", en: "Economy" },
  weather_disaster: { bn: "আবহাওয়া ও দুর্যোগ", en: "Weather & Disaster" },
  civic: { bn: "নাগরিক সেবা", en: "Civic" },
  crime: { bn: "অপরাধ ও আইনশৃঙ্খলা", en: "Crime" },
  health: { bn: "স্বাস্থ্য", en: "Health" },
  education: { bn: "শিক্ষা", en: "Education" },
  other: { bn: "অন্যান্য", en: "Other" },
};

export const PRECISION_LABELS: Record<LocationPrecision, { bn: string; en: string }> = {
  Exact: { bn: "সুনির্দিষ্ট স্থান", en: "Exact" },
  Upazila: { bn: "উপজেলা", en: "Upazila" },
  "District-wide": { bn: "জেলাব্যাপী", en: "District-wide" },
  National: { bn: "জাতীয়", en: "National" },
};

export const TIME_CONFIDENCE_LABELS: Record<
  EventTimeConfidence,
  { bn: string; en: string }
> = {
  high: { bn: "উচ্চ নির্ভুলতা", en: "High confidence" },
  medium: { bn: "মাঝারি নির্ভুলতা", en: "Medium confidence" },
  fallback: { bn: "প্রকাশের সময় অনুযায়ী", en: "Published fallback" },
};

export const SCOPE_LABELS: Record<OutletScope, { bn: string; en: string }> = {
  international: { bn: "আন্তর্জাতিক ও ওয়্যার", en: "International & Wire" },
  national: { bn: "জাতীয়", en: "National" },
  local: { bn: "স্থানীয় / জেলা", en: "Local / District" },
};

export const SCOPE_SHORT_LABELS: Record<OutletScope, { bn: string; en: string }> = {
  international: { bn: "আন্তর্জাতিক", en: "Intl" },
  national: { bn: "জাতীয়", en: "National" },
  local: { bn: "স্থানীয়", en: "Local" },
};

export const CONTENT_TYPE_LABELS: Record<ContentType, { bn: string; en: string }> = {
  news: { bn: "সংবাদ", en: "News" },
  analysis: { bn: "বিশ্লেষণ", en: "Analysis" },
  editorial: { bn: "সম্পাদকীয়", en: "Editorial" },
  opinion: { bn: "মতামত", en: "Opinion" },
  feature: { bn: "ফিচার", en: "Feature" },
};

export const ALL_CONTENT_TYPES: readonly ContentType[] = [
  "news",
  "analysis",
  "editorial",
  "opinion",
  "feature",
] as const;

export const FILTER_LANGUAGE_LABELS: Record<FilterLanguage, { bn: string; en: string }> = {
  bn: { bn: "বাংলা", en: "Bangla" },
  en: { bn: "ইংরেজি", en: "English" },
  bilingual: { bn: "দ্বিভাষিক BN+EN", en: "Bilingual BN+EN" },
};

export const COVERAGE_SCOPE_FILTER_LABELS: Record<
  CoverageScopeFilter,
  { bn: string; en: string }
> = {
  international: { bn: "আন্তর্জাতিক", en: "International" },
  national: { bn: "জাতীয়", en: "National" },
  local: { bn: "স্থানীয়", en: "Local" },
  local_only: { bn: "শুধু স্থানীয়", en: "Local-Only" },
};

export const SORT_MODE_LABELS: Record<ClusterSortMode, { bn: string; en: string }> = {
  relevance: { bn: "প্রাসঙ্গিকতা", en: "Relevance" },
  newest: { bn: "নতুন আগে", en: "Latest" },
  oldest: { bn: "পুরোনো আগে", en: "Oldest" },
  corroboration: { bn: "সর্বোচ্চ সহ-প্রতিবেদন", en: "Highest Corroboration" },
  sources: { bn: "সর্বাধিক সূত্র", en: "Most Sources" },
};

export const ALL_ALERT_CATEGORIES: readonly AlertCategory[] = [
  "weather_cyclone",
  "flood",
  "earthquake",
  "agriculture",
  "health",
  "cyber",
  "power",
  "transport",
  "fact_check",
  "unrest",
  "law_enforcement",
  "multi_hazard",
] as const;

export const ALL_ALERT_SEVERITIES: readonly AlertSeverity[] = [
  "extreme",
  "severe",
  "moderate",
  "minor",
] as const;

export const ALERT_CATEGORY_LABELS: Record<AlertCategory, { bn: string; en: string }> = {
  weather_cyclone: { bn: "আবহাওয়া ও ঘূর্ণিঝড়", en: "Weather & Cyclone" },
  flood: { bn: "বন্যা ও নদ-নদী", en: "Flood" },
  earthquake: { bn: "ভূমিকম্প", en: "Earthquake" },
  agriculture: { bn: "কৃষি আবহাওয়া", en: "Agriculture" },
  health: { bn: "জনস্বাস্থ্য", en: "Public Health" },
  cyber: { bn: "সাইবার নিরাপত্তা", en: "Cybersecurity" },
  power: { bn: "বিদ্যুৎ ও গ্রিড", en: "Power & Grid" },
  transport: { bn: "নৌ ও সড়ক পরিবহন", en: "Transport" },
  fact_check: { bn: "তথ্য যাচাই", en: "Fact Check" },
  unrest: { bn: "অস্থিরতা ও অবরোধ", en: "Unrest & Protests" },
  law_enforcement: { bn: "আইনশৃঙ্খলা ও অভিযান", en: "Law Enforcement" },
  multi_hazard: { bn: "বহু-দুর্যোগ", en: "Multi-Hazard" },
};

export const ALERT_SEVERITY_LABELS: Record<AlertSeverity, { bn: string; en: string }> = {
  extreme: { bn: "অতি জরুরি", en: "Extreme" },
  severe: { bn: "গুরুতর", en: "Severe" },
  moderate: { bn: "মাঝারি", en: "Moderate" },
  minor: { bn: "সাধারণ", en: "Minor" },
};

export const ALERT_URGENCY_LABELS: Record<AlertUrgency, { bn: string; en: string }> = {
  immediate: { bn: "তাৎক্ষণিক", en: "Immediate" },
  expected: { bn: "আসন্ন", en: "Expected" },
  future: { bn: "ভবিষ্যৎ", en: "Future" },
  past: { bn: "অতীত", en: "Past" },
  unknown: { bn: "অনির্ধারিত", en: "Unknown" },
};

export interface Dictionary {
  brandTitle: string;
  brandSubtitle: string;
  editionBadge: string;
  backToFeed: string;
  searchPlaceholder: string;
  searchButton: string;
  resetFilters: string;
  allDivisions: string;
  allDistricts: string;
  allPrecisions: string;
  allCategories: string;
  corrAll: string;
  corr50: string;
  corr70: string;
  corr85: string;
  corrFilterLabel: string;
  divisionLabel: string;
  districtLabel: string;
  precisionLabel: string;
  categoryLabel: string;
  dateLabel: string;
  travelAlertsOnly: string;
  travelAlertBadge: string;
  nationalScope: string;
  resultsCount: string;
  noResultsTitle: string;
  noResultsBody: string;
  apiOfflineTitle: string;
  apiOfflineBody: string;
  notFoundTitle: string;
  notFoundBody: string;
  fullStoryCta: string;
  viewOnMap: string;
  viewNationalOnMap: string;
  loadNextPage: string;
  corroborationLabel: string;
  corrBroadlyConfirmed: string;
  corrCorroborated: string;
  corrMultiSource: string;
  corrSingleSource: string;
  originalSources: string;
  syndicatedDuplicates: string;
  scopeIntlShort: string;
  scopeNationalShort: string;
  scopeLocalShort: string;
  attributedSummaryTitle: string;
  attributedSummaryHint: string;
  claimsTitle: string;
  claimsHint: string;
  selectClaimPrompt: string;
  verbatimQuoteLabel: string;
  openOriginalArticle: string;
  allClaimsFilter: string;
  filteredByOutlet: string;
  eventTimeLabel: string;
  publishedTimeLabel: string;
  locationLabel: string;
  timelineTitle: string;
  timelineEmpty: string;
  revisionLabel: string;
  whatChangedLabel: string;
  showSnapshot: string;
  hideSnapshot: string;
  wireAuditTitle: string;
  wireAuditSubtitle: string;
  originalReportingTab: string;
  wireDuplicatesTab: string;
  noOriginalArticles: string;
  noWireDuplicates: string;
  duplicateOfLabel: string;
  storyThreadTitle: string;
  parentClusterLabel: string;
  followupClustersLabel: string;
  noRelatedClusters: string;
  languageBn: string;
  languageEn: string;
  // Ground News Editorial Shell & Briefing labels
  topTagline: string;
  exploreMap: string;
  openLiveMap: string;
  navBriefing: string;
  navNational: string;
  navBlindspot: string;
  navLocal: string;
  navTravelAlerts: string;
  trendingTopics: string;
  intelligence: string;
  dailyBriefing: string;
  topNewsStories: string;
  blindspotTitle: string;
  blindspotExplainer: string;
  viewBlindspotFeed: string;
  dailyLocalNewsTitle: string;
  dailyLocalNewsBody: string;
  selectDistrictPlaceholder: string;
  searchDistrictPlaceholder: string;
  setLocationCta: string;
  readMore: string;
  latestPrefix: string;
  newsSuffix: string;
  blindspotsSuffix: string;
  mapWatchTitle: string;
  mapWatchBody: string;
  latestNewsStories: string;
  loadMoreStories: string;
  exploreTopicsDivisions: string;
  sourcesWord: string;
  corroborationWord: string;
  storiesWord: string;
  minRead: string;
  andMore: string;
  blindspotTag: string;
  localFeedHeading: string;
  blindspotFeedHeading: string;
  filteredFeedHeading: string;
  wireShort: string;
  // Story Detail 2-Column Dossier & Research Workbench
  keyTakeawaysTitle: string;
  keyTakeawaysHint: string;
  inlineEvidenceLabel: string;
  viewAllEvidence: string;
  tabCoverage: string;
  tabEvidence: string;
  tabTimeline: string;
  coverageSearchPlaceholder: string;
  filterAll: string;
  filterOriginal: string;
  filterWire: string;
  allScopes: string;
  allLanguages: string;
  sortByScope: string;
  sortChronological: string;
  showMoreArticles: string;
  noMatchingArticles: string;
  showAllRevisions: string;
  showMilestonesOnly: string;
  milestonesSummary: string;
  verbatimMatchesClaim: string;
  claimEvidenceHeading: string;
  factSheetTitle: string;
  coverageSpanLabel: string;
  languagesLabel: string;
  credibilityTitle: string;
  blindspotWarning: string;
  blindspotEmptyTitle: string;
  blindspotEmptyBody: string;
  copyCitationLabel: string;
  copiedLabel: string;
  citeMarkdown: string;
  citeApa: string;
  citeBibtex: string;
  citeBrief: string;
  // Homepage UX Redesign
  verifiedBriefingTitle: string;
  seeAllVerified: string;
  activeAlertsTitle: string;
  viewAllAlerts: string;
  verifiedStoriesStat: string;
  travelAlertsStat: string;
  moreOutletsSuffix: string;
  streamTabAll: string;
  streamTabVerified: string;
  streamTabLocal: string;
  streamTabBlindspot: string;
  sortNewest: string;
  sortHighestCorroboration: string;
  sortMostSources: string;
  toggleFiltersLabel: string;
  noStreamMatches: string;
  // Hybrid Broadsheet Lower Bands & Sticky Rail
  showMoreInStream: string;
  mediaPulseTitle: string;
  topActiveOutlets: string;
  divisionActivityTitle: string;
  opinionDeskTitle: string;
  opinionDeskSubtitle: string;
  categoryDesksTitle: string;
  regionalDeskTitle: string;
  regionalDeskSubtitle: string;
  viewDivisionFeed: string;
  exploreDivisionMap: string;
  latestRevisionBadge: string;
  newSourceAddedPrefix: string;
  initialSourcePrefix: string;
  linkedThreadCount: string;
  showOlderRevisions: string;
  showLatestRevisions: string;
  leadCarouselLabel: string;
  prevLeadDispatch: string;
  nextLeadDispatch: string;
  pauseAutoShuffle: string;
  resumeAutoShuffle: string;
  goToDispatchPrefix: string;
  // Official Public-Safety Alerts
  navOfficialAlerts: string;
  officialAlertsTitle: string;
  officialAlertsSubtitle: string;
  viewAllOfficialAlerts: string;
  highPriorityBadge: string;
  highPriorityOnlyLabel: string;
  allAlertCategories: string;
  allAlertSeverities: string;
  affectedDistrictsLabel: string;
  issuedAtLabel: string;
  expiresAtLabel: string;
  agencyLabel: string;
  safetyInstructionsLabel: string;
  openOfficialSource: string;
  viewAlertsOnMap: string;
  showAlertDetails: string;
  hideAlertDetails: string;
  noActiveAlertsTitle: string;
  noActiveAlertsBody: string;
  alertsApiUnavailableBody: string;
  activeAlertsStatLabel: string;
  highPriorityStatLabel: string;
  activeAgenciesStatLabel: string;
  moreDistrictsSuffix: string;
  // Developing Events (Contract v2.5)
  navDevelopingEvents: string;
  developingEventsTitle: string;
  developingEventsSubtitle: string;
  eventTierCrisis: string;
  eventTierTrending: string;
  eventStatusDeveloping: string;
  eventStatusMonitoring: string;
  eventStatusResolved: string;
  eventStatusArchived: string;
  eventPinnedLabel: string;
  situationSoFarTitle: string;
  otherDevelopingEventsLabel: string;
  openFullEventDossier: string;
  trackOnMap: string;
  dayPrefix: string;
  daysSpanSuffix: string;
  updatesCountSuffix: string;
  allDevelopingEventsLink: string;
  noDevelopingEventsTitle: string;
  noDevelopingEventsBody: string;
  eventNotFoundTitle: string;
  eventNotFoundBody: string;
  eventsApiUnavailableBody: string;
  backToAllEvents: string;
  partOfDevelopingEventLabel: string;
  viewFullTimelineCta: string;
  chronologicalTimelineTitle: string;
  oldestFirstLabel: string;
  latestFirstLabel: string;
  inspectClusterTraceback: string;
  viewStepOnMap: string;
  affectedDistrictsHeading: string;
  spotlightBadgeLabel: string;
  activeTrackedSectionTitle: string;
  recentArchivedSectionTitle: string;
  filterTierAll: string;
  stepLabel: string;
  // Advanced Multi-Facet Feed Filters
  moreFiltersLabel: string;
  clearSearchLabel: string;
  localBlindspotQuick: string;
  developingQuick: string;
  timeWindowLabel: string;
  presetAllDates: string;
  presetToday: string;
  preset24h: string;
  preset7d: string;
  preset30d: string;
  presetCustom: string;
  fromDateLabel: string;
  toDateLabel: string;
  upazilaLabel: string;
  allUpazilas: string;
  searchUpazilaPlaceholder: string;
  loadingOptions: string;
  noMatchingOptions: string;
  includeMentionedDistrictsLabel: string;
  sortLabel: string;
  sortRelevance: string;
  sortOldest: string;
  contentTypeLabel: string;
  languageFilterLabel: string;
  langAll: string;
  langBn: string;
  langEn: string;
  langBilingual: string;
  minSourcesLabel: string;
  sourcesAny: string;
  coverageScopeFilterLabel: string;
  scopeFilterAll: string;
  scopeFilterIntl: string;
  scopeFilterNational: string;
  scopeFilterLocal: string;
  scopeFilterLocalOnly: string;
  outletsLabel: string;
  allOutlets: string;
  searchOutletPlaceholder: string;
  searchCategoryPlaceholder: string;
  presetVerifiedToday: string;
  presetDistrictBlindspots: string;
  presetIntlCoverage: string;
  presetBilingualCorroborated: string;
  editorialPresetsLabel: string;
  nationalGeoConflictTitle: string;
  includeLocalizedPrecisionCta: string;
  clearLocationCta: string;
  advancedFiltersButtonLabel: string;
}

export const EVENT_STATUS_LABELS: Record<
  DevelopingEventStatus,
  { bn: string; en: string }
> = {
  developing: { bn: "চলমান", en: "Developing" },
  monitoring: { bn: "পর্যবেক্ষণে", en: "Monitoring" },
  resolved: { bn: "সমাধানকৃত", en: "Resolved" },
  archived: { bn: "সংরক্ষিত", en: "Archived" },
};

export const EVENT_TIER_LABELS: Record<
  DevelopingEventTier,
  { bn: string; en: string }
> = {
  crisis: { bn: "সংবেদনশীল সংকট", en: "Sensitive Crisis" },
  trending: { bn: "প্রধান জাতীয় ঘটনা", en: "Major Storyline" },
};

const DICTIONARIES: Record<LanguageCode, Dictionary> = {
  bn: {
    brandTitle: "অপরাজেয় সংবাদ বিশ্লেষণ",
    brandSubtitle: "সূত্রের পরিসর, সহ-প্রতিবেদন সূচক ও ইভেন্ট ট্রেসব্যাক পোর্টাল",
    editionBadge: "বাংলাদেশ • BST (Asia/Dhaka)",
    backToFeed: "সংবাদ ফিডে ফিরুন",
    searchPlaceholder: "খবর, জেলা বা সূত্র খুঁজুন...",
    searchButton: "অনুসন্ধান",
    resetFilters: "ফিল্টার মুছুন",
    allDivisions: "সব বিভাগ (৮টি)",
    allDistricts: "সব জেলা (৬৪টি)",
    allPrecisions: "সব অবস্থান স্তর",
    allCategories: "সব বিষয়",
    corrAll: "সব স্কোর",
    corr50: "৫০+ একাধিক সূত্র",
    corr70: "৭০+ বহু-সূত্র সমর্থিত",
    corr85: "৮৫+ ব্যাপকভাবে নিশ্চিত",
    corrFilterLabel: "সহ-প্রতিবেদন",
    divisionLabel: "বিভাগ",
    districtLabel: "জেলা",
    precisionLabel: "অবস্থান নির্ভুলতা",
    categoryLabel: "বিষয়",
    dateLabel: "তারিখ (BST)",
    travelAlertsOnly: "শুধু যাতায়াত সতর্কতা",
    travelAlertBadge: "যাতায়াত সতর্কতা",
    nationalScope: "জাতীয় পর্যায়",
    resultsCount: "মোট ঘটনা",
    noResultsTitle: "কোনো সংবাদ ক্লাস্টার পাওয়া যায়নি",
    noResultsBody: "আপনার নির্ধারিত ফিল্টার বা অনুসন্ধানের সাথে মিলে এমন কোনো ঘটনা এই মুহূর্তে নেই।",
    apiOfflineTitle: "ব্যাকএন্ড API বর্তমানে সংযুক্ত নয়",
    apiOfflineBody: "নিউজ ইন্টেলিজেন্স সার্ভার (localhost:8000) চালু হলে এখানে লাইভ সংবাদ ক্লাস্টার ও ট্রেসব্যাক তথ্য প্রদর্শিত হবে।",
    notFoundTitle: "সংবাদ ক্লাস্টারটি পাওয়া যায়নি",
    notFoundBody: "অনুরোধকৃত ক্লাস্টারটি মুছে ফেলা হয়েছে অথবা অন্য ক্লাস্টারে একীভূত হয়েছে।",
    fullStoryCta: "পূর্ণ বিবরণ ও ট্রেসব্যাক",
    viewOnMap: "মানচিত্রে দেখুন",
    viewNationalOnMap: "জাতীয় মানচিত্র",
    loadNextPage: "আরও সংবাদ দেখুন",
    corroborationLabel: "সহ-প্রতিবেদন সূচক",
    corrBroadlyConfirmed: "ব্যাপকভাবে নিশ্চিত",
    corrCorroborated: "বহু-সূত্র সমর্থিত",
    corrMultiSource: "একাধিক সূত্র",
    corrSingleSource: "একক সূত্র",
    originalSources: "মৌলিক প্রতিবেদন",
    syndicatedDuplicates: "সিন্ডিকেটেড / কপি",
    scopeIntlShort: "আন্তর্জাতিক",
    scopeNationalShort: "জাতীয়",
    scopeLocalShort: "স্থানীয়",
    attributedSummaryTitle: "সূত্র-উদ্ধৃত সারসংক্ষেপ",
    attributedSummaryHint: "যেকোনো [সংবাদমাধ্যম] ট্যাগে ক্লিক করে তার সমর্থিত দাবি ও মূল উদ্ধৃতি দেখুন।",
    claimsTitle: "দাবি-ভিত্তিক প্রমাণ ও উদ্ধৃতি",
    claimsHint: "প্রতিটি দাবিতে ক্লিক করলে মূল প্রতিবেদনের হুবহু উদ্ধৃতি প্রদর্শিত হবে।",
    selectClaimPrompt: "প্রমাণ দেখতে বাম দিক থেকে বা নিচ থেকে একটি দাবি নির্বাচন করুন।",
    verbatimQuoteLabel: "মূল প্রতিবেদনের হুবহু উদ্ধৃতি",
    openOriginalArticle: "মূল প্রতিবেদন পড়ুন",
    allClaimsFilter: "সব দাবি দেখুন",
    filteredByOutlet: "নির্বাচিত মাধ্যম:",
    eventTimeLabel: "ঘটনার সময়",
    publishedTimeLabel: "প্রথম প্রকাশ",
    locationLabel: "অবস্থান",
    timelineTitle: "ঘটনার বিবর্তন টাইমলাইন (সংশোধন ইতিহাস)",
    timelineEmpty: "এখনও কোনো সংশোধন ইতিহাস নথিভুক্ত হয়নি।",
    revisionLabel: "সংশোধন",
    whatChangedLabel: "যা পরিবর্তিত হয়েছে",
    showSnapshot: "এই সংস্করণের বিস্তারিত দেখুন",
    hideSnapshot: "বিস্তারিত লুকান",
    wireAuditTitle: "ওয়্যার-কপি ও মূল প্রতিবেদন নিরীক্ষা",
    wireAuditSubtitle: "যেসব কপি-পেস্ট বা সিন্ডিকেটেড প্রতিবেদন সহ-প্রতিবেদন সূচক গণনা থেকে আলাদা রাখা হয়েছে।",
    originalReportingTab: "মৌলিক প্রতিবেদন",
    wireDuplicatesTab: "ওয়্যার / সিন্ডিকেটেড কপি",
    noOriginalArticles: "কোনো মৌলিক প্রতিবেদন পাওয়া যায়নি।",
    noWireDuplicates: "এই ঘটনায় কোনো ওয়্যার ডুপ্লিকেট শনাক্ত হয়নি।",
    duplicateOfLabel: "মূল প্রতিবেদনের কপি:",
    storyThreadTitle: "সম্পর্কিত ঘটনার ধারা",
    parentClusterLabel: "পূর্ববর্তী মূল ঘটনা",
    followupClustersLabel: "পরবর্তী ফলো-আপ ঘটনা",
    noRelatedClusters: "এই ঘটনার সাথে যুক্ত কোনো পূর্ববর্তী বা ফলো-আপ ক্লাস্টার নেই।",
    languageBn: "বাংলা",
    languageEn: "English",
    topTagline: "বাংলাদেশের প্রতিটি সংবাদের পেছনের সব সূত্র যাচাই করুন",
    exploreMap: "মানচিত্র দেখুন",
    openLiveMap: "লাইভ মানচিত্র খুলুন",
    navBriefing: "ব্রিফিং",
    navNational: "জাতীয়",
    navBlindspot: "স্থানীয় ব্লাইন্ডস্পট",
    navLocal: "স্থানীয়",
    navTravelAlerts: "যাতায়াত সতর্কতা",
    trendingTopics: "ট্রেন্ডিং বিষয়",
    intelligence: "বিডি সংস্করণ",
    dailyBriefing: "দৈনিক ব্রিফিং",
    topNewsStories: "শীর্ষ সংবাদ",
    blindspotTitle: "স্থানীয় ব্লাইন্ডস্পট",
    blindspotExplainer: "জেলা পর্যায়ের সংবাদমাধ্যমে প্রকাশিত কিন্তু এখনো জাতীয় মাধ্যমে আসেনি।",
    viewBlindspotFeed: "ব্লাইন্ডস্পট ফিড দেখুন",
    dailyLocalNewsTitle: "দৈনিক স্থানীয় সংবাদ",
    dailyLocalNewsBody: "আপনার জেলার যাচাইকৃত ঘটনা ও সতর্কতা সরাসরি জানুন।",
    selectDistrictPlaceholder: "জেলা নির্বাচন করুন...",
    searchDistrictPlaceholder: "জেলার নাম লিখুন...",
    setLocationCta: "অবস্থান নির্ধারণ করুন",
    readMore: "আরও পড়ুন",
    latestPrefix: "সর্বশেষ",
    newsSuffix: "সংবাদ",
    blindspotsSuffix: "ব্লাইন্ডস্পট",
    mapWatchTitle: "লাইভ মানচিত্র ও যাচাইকরণ পর্যবেক্ষণ",
    mapWatchBody: "ঘটনার সময়ভিত্তিক অবস্থান, ট্রাভেল অ্যালার্ট ও উৎস পরিসর সরাসরি ইন্টারেক্টিভ মানচিত্রে দেখুন।",
    latestNewsStories: "সর্বশেষ সংবাদ বিশ্লেষণ",
    loadMoreStories: "আরও সংবাদ লোড করুন",
    exploreTopicsDivisions: "বিষয় ও বিভাগসমূহ",
    sourcesWord: "টি সূত্র",
    corroborationWord: "সহ-প্রতিবেদন",
    storiesWord: "টি ঘটনা",
    minRead: "৩ মিনিট পাঠ",
    andMore: "এবং আরও।",
    blindspotTag: "স্থানীয় ব্লাইন্ডস্পট",
    localFeedHeading: "স্থানীয় ও জেলা পর্যায়ের সংবাদ",
    blindspotFeedHeading: "স্থানীয় ব্লাইন্ডস্পট — জেলা পর্যায়ের একান্ত প্রতিবেদন",
    filteredFeedHeading: "সংবাদ বিশ্লেষণ ফিড",
    wireShort: "ওয়্যার",
    keyTakeawaysTitle: "মূল সারসংক্ষেপ ও তথ্যবিন্দু",
    keyTakeawaysHint: "যেকোনো [সংবাদমাধ্যম] ট্যাগে ক্লিক করে সরাসরি মূল উদ্ধৃতি দেখুন।",
    inlineEvidenceLabel: "নির্বাচিত মাধ্যমের প্রমাণ",
    viewAllEvidence: "সব দাবি ও উদ্ধৃতি দেখুন",
    tabCoverage: "সংবাদ কভারেজ ও শিরোনাম",
    tabEvidence: "দাবি ও মূল উদ্ধৃতি",
    tabTimeline: "বিবর্তন টাইমলাইন",
    coverageSearchPlaceholder: "শিরোনাম বা সংবাদমাধ্যম খুঁজুন...",
    filterAll: "সব",
    filterOriginal: "মৌলিক",
    filterWire: "ওয়্যার কপি",
    allScopes: "সব পরিসর",
    allLanguages: "সব ভাষা",
    sortByScope: "পরিসর অনুযায়ী",
    sortChronological: "সময় অনুযায়ী",
    showMoreArticles: "আরও প্রতিবেদন দেখুন",
    noMatchingArticles: "বর্তমান ফিল্টার অনুযায়ী কোনো প্রতিবেদন পাওয়া যায়নি।",
    showAllRevisions: "সব সংশোধন দেখুন",
    showMilestonesOnly: "শুধু গুরুত্বপূর্ণ ধাপ দেখুন",
    milestonesSummary: "গুরুত্বপূর্ণ পরিবর্তনসমূহ প্রদর্শিত হচ্ছে",
    verbatimMatchesClaim: "মূল প্রতিবেদনের হুবহু অংশ",
    claimEvidenceHeading: "দাবির মূল উদ্ধৃতি",
    factSheetTitle: "ঘটনার সংক্ষিপ্ত তথ্যপত্র",
    coverageSpanLabel: "প্রতিবেদন প্রকাশের ব্যাপ্তি",
    languagesLabel: "ভাষাভিত্তিক কভারেজ",
    credibilityTitle: "সহ-প্রতিবেদন ও সূত্রের ব্যাপ্তি",
    blindspotWarning: "এখনো জাতীয় বা আন্তর্জাতিক মাধ্যমে আসেনি — শুধুমাত্র জেলা পর্যায়ের প্রতিবেদন।",
    blindspotEmptyTitle: "এই মুহূর্তে কোনো স্থানীয়-একান্ত ব্লাইন্ডস্পট নেই",
    blindspotEmptyBody: "সাম্প্রতিক জেলা পর্যায়ের সব ঘটনা জাতীয় বা আন্তর্জাতিক সংবাদমাধ্যমেও প্রতিফলিত হয়েছে।",
    copyCitationLabel: "তথ্যসূত্র কপি",
    copiedLabel: "কপি হয়েছে",
    citeMarkdown: "Markdown লিংক",
    citeApa: "APA তথ্যসূত্র",
    citeBibtex: "BibTeX এন্ট্রি",
    citeBrief: "সংক্ষিপ্ত নোট",
    verifiedBriefingTitle: "শীর্ষ যাচাইকৃত সংবাদ",
    seeAllVerified: "সব ৭০+ দেখুন",
    activeAlertsTitle: "সক্রিয় যাতায়াত ও নাগরিক সতর্কতা",
    viewAllAlerts: "সব সতর্কতা দেখুন",
    verifiedStoriesStat: "যাচাইকৃত",
    travelAlertsStat: "সতর্কতা",
    moreOutletsSuffix: "আরও",
    streamTabAll: "সর্বশেষ সব",
    streamTabVerified: "বহু-সূত্র যাচাইকৃত",
    streamTabLocal: "স্থানীয়",
    streamTabBlindspot: "স্থানীয় ব্লাইন্ডস্পট",
    sortNewest: "নতুন আগে",
    sortHighestCorroboration: "সর্বোচ্চ সহ-প্রতিবেদন",
    sortMostSources: "সর্বাধিক সূত্র",
    toggleFiltersLabel: "উন্নত ফিল্টার",
    noStreamMatches: "এই ফিল্টারে সাম্প্রতিক কোনো ঘটনা নেই।",
    showMoreInStream: "আরও খবর দেখান",
    mediaPulseTitle: "সংবাদমাধ্যম ও উৎস পালস",
    topActiveOutlets: "সক্রিয় সংবাদমাধ্যম",
    divisionActivityTitle: "বিভাগভিত্তিক সংবাদ প্রবাহ",
    opinionDeskTitle: "মতামত, বিশ্লেষণ ও ফিচার",
    opinionDeskSubtitle: "মূল সংবাদ প্রবাহের বাইরে সম্পাদকীয়, গভীর বিশ্লেষণ ও বিশেষ প্রতিবেদন।",
    categoryDesksTitle: "বিভাগীয় ডেস্ক",
    regionalDeskTitle: "আঞ্চলিক ডেস্ক — ৮ বিভাগ",
    regionalDeskSubtitle: "যেকোনো বিভাগ নির্বাচন করে সেই অঞ্চলের সর্বশেষ যাচাইকৃত স্থানীয় প্রতিবেদন দেখুন।",
    viewDivisionFeed: "এই বিভাগের সব খবর",
    exploreDivisionMap: "মানচিত্রে বিভাগ দেখুন",
    latestRevisionBadge: "সর্বশেষ",
    newSourceAddedPrefix: "নতুন সূত্র",
    initialSourcePrefix: "প্রথম সূত্র",
    linkedThreadCount: "সংযুক্ত ধারা",
    showOlderRevisions: "পুরোনো সংস্করণ দেখুন",
    showLatestRevisions: "সর্বশেষ ৫টি দেখুন",
    leadCarouselLabel: "প্রধান যাচাইকৃত সংবাদ স্লাইডার",
    prevLeadDispatch: "পূর্ববর্তী প্রধান সংবাদ",
    nextLeadDispatch: "পরবর্তী প্রধান সংবাদ",
    pauseAutoShuffle: "অটো-শাফল বিরতি",
    resumeAutoShuffle: "অটো-শাফল চালু",
    goToDispatchPrefix: "প্রধান সংবাদ",
    navOfficialAlerts: "সরকারি সতর্কতা",
    officialAlertsTitle: "সরকারি জননিরাপত্তা ও দুর্যোগ সতর্কতা",
    officialAlertsSubtitle:
      "বিএমডি আবহাওয়া বুলেটিন, কৃষি সতর্কবার্তা ও ভূমিকম্প পর্যবেক্ষণ কেন্দ্র থেকে সরাসরি সংগৃহীত সক্রিয় সতর্কতা।",
    viewAllOfficialAlerts: "সব সরকারি সতর্কতা",
    highPriorityBadge: "উচ্চ অগ্রাধিকার",
    highPriorityOnlyLabel: "শুধু উচ্চ অগ্রাধিকার",
    allAlertCategories: "সব সতর্কতার ধরন",
    allAlertSeverities: "সব তীব্রতা স্তর",
    affectedDistrictsLabel: "সংশ্লিষ্ট জেলা",
    issuedAtLabel: "জারির সময়",
    expiresAtLabel: "মেয়াদ শেষ",
    agencyLabel: "সংস্থা",
    safetyInstructionsLabel: "করনীয় ও নিরাপত্তা নির্দেশনা",
    openOfficialSource: "মূল বুলেটিন দেখুন",
    viewAlertsOnMap: "মানচিত্রে সতর্কতা দেখুন",
    showAlertDetails: "পূর্ণ বিবরণ ও নির্দেশনা",
    hideAlertDetails: "বিবরণ লুকান",
    noActiveAlertsTitle: "এই মুহূর্তে কোনো সক্রিয় সতর্কতা নেই",
    noActiveAlertsBody: "আপনার নির্বাচিত ফিল্টার অনুযায়ী কোনো সক্রিয় সরকারি সতর্কতা পাওয়া যায়নি।",
    alertsApiUnavailableBody:
      "সক্রিয় নিউজ API-তে সরকারি সতর্কতা এন্ডপয়েন্ট (/api/v1/alerts) এখনো সংযুক্ত নয় বা সাময়িকভাবে অনুপলব্ধ।",
    activeAlertsStatLabel: "সক্রিয় সতর্কতা",
    highPriorityStatLabel: "উচ্চ অগ্রাধিকার",
    activeAgenciesStatLabel: "সক্রিয় সংস্থা",
    moreDistrictsSuffix: "আরও জেলা",
    navDevelopingEvents: "চলমান ঘটনা",
    developingEventsTitle: "চলমান ঘটনা ও বহু-দিবসীয় সংকট",
    developingEventsSubtitle:
      "একাধিক দিন ও জেলা জুড়ে বিস্তৃত উচ্চ-অগ্রাধিকার সংকট এবং প্রধান জাতীয় ঘটনার কালানুক্রমিক ডসিয়ার।",
    eventTierCrisis: "সংবেদনশীল সংকট",
    eventTierTrending: "প্রধান জাতীয় ঘটনা",
    eventStatusDeveloping: "চলমান",
    eventStatusMonitoring: "পর্যবেক্ষণে",
    eventStatusResolved: "সমাধানকৃত",
    eventStatusArchived: "সংরক্ষিত",
    eventPinnedLabel: "পিনকৃত স্পটলাইট",
    situationSoFarTitle: "এখন পর্যন্ত পরিস্থিতি",
    otherDevelopingEventsLabel: "অন্যান্য চলমান ঘটনা",
    openFullEventDossier: "পূর্ণ ঘটনা ডসিয়ার",
    trackOnMap: "মানচিত্রে দেখুন",
    dayPrefix: "দিন",
    daysSpanSuffix: "দিনের ধারা",
    updatesCountSuffix: "টি ধাপ",
    allDevelopingEventsLink: "সব চলমান ঘটনা দেখুন",
    noDevelopingEventsTitle: "কোনো চলমান ঘটনা শনাক্ত হয়নি",
    noDevelopingEventsBody:
      "এই মুহূর্তে নির্বাচিত ফিল্টার অনুযায়ী কোনো সক্রিয় বা সাম্প্রতিক বহু-দিবসীয় ঘটনা নেই।",
    eventNotFoundTitle: "চলমান ঘটনাটি পাওয়া যায়নি",
    eventNotFoundBody:
      "অনুরোধকৃত বহু-দিবসীয় ঘটনা ডসিয়ারটি বিদ্যমান নেই অথবা সরিয়ে নেওয়া হয়েছে।",
    eventsApiUnavailableBody:
      "সক্রিয় নিউজ API-তে চলমান ঘটনা এন্ডপয়েন্ট (/api/v1/news/events) এখনো সংযুক্ত নয় বা সাময়িকভাবে অনুপলব্ধ।",
    backToAllEvents: "সব চলমান ঘটনায় ফিরুন",
    partOfDevelopingEventLabel: "চলমান ঘটনার অংশ",
    viewFullTimelineCta: "পূর্ণ টাইমলাইন দেখুন",
    chronologicalTimelineTitle: "দিনভিত্তিক কালানুক্রমিক অগ্রগতি",
    oldestFirstLabel: "পুরোনো আগে (দিন ১ →)",
    latestFirstLabel: "সর্বশেষ আগে",
    inspectClusterTraceback: "ক্লাস্টার ট্রেসব্যাক দেখুন",
    viewStepOnMap: "মানচিত্রে এই ধাপ দেখুন",
    affectedDistrictsHeading: "সংশ্লিষ্ট জেলাসমূহ",
    spotlightBadgeLabel: "প্রধান স্পটলাইট",
    activeTrackedSectionTitle: "সক্রিয় চলমান ঘটনাসমূহ",
    recentArchivedSectionTitle: "সাম্প্রতিক সমাধান ও সংরক্ষিত ঘটনা (১৪ দিন)",
    filterTierAll: "সব ধরন",
    stepLabel: "ধাপ",
    moreFiltersLabel: "আরও ফিল্টার",
    clearSearchLabel: "অনুসন্ধান মুছুন",
    localBlindspotQuick: "স্থানীয় ব্লাইন্ডস্পট",
    developingQuick: "চলমান ঘটনা",
    timeWindowLabel: "সময়সীমা (BST)",
    presetAllDates: "সব সময়",
    presetToday: "আজ",
    preset24h: "২৪ ঘণ্টা",
    preset7d: "৭ দিন",
    preset30d: "৩০ দিন",
    presetCustom: "নির্দিষ্ট",
    fromDateLabel: "শুরু",
    toDateLabel: "শেষ",
    upazilaLabel: "উপজেলা / সিটি কর্পোরেশন",
    allUpazilas: "সব উপজেলা",
    searchUpazilaPlaceholder: "উপজেলা খুঁজুন...",
    loadingOptions: "লোড হচ্ছে...",
    noMatchingOptions: "কোনো ফলাফল পাওয়া যায়নি",
    includeMentionedDistrictsLabel: "উল্লিখিত জেলাসহ",
    sortLabel: "সাজান",
    sortRelevance: "প্রাসঙ্গিকতা",
    sortOldest: "পুরোনো আগে",
    contentTypeLabel: "প্রতিবেদনের ধরন",
    languageFilterLabel: "ভাষা",
    langAll: "সব",
    langBn: "বাংলা",
    langEn: "EN",
    langBilingual: "দ্বিভাষিক BN+EN",
    minSourcesLabel: "ন্যূনতম মৌলিক সূত্র",
    sourcesAny: "যেকোনো",
    coverageScopeFilterLabel: "সংবাদমাধ্যম পরিসর",
    scopeFilterAll: "সব পরিসর",
    scopeFilterIntl: "আন্তর্জাতিক",
    scopeFilterNational: "জাতীয়",
    scopeFilterLocal: "স্থানীয়",
    scopeFilterLocalOnly: "শুধু স্থানীয়",
    outletsLabel: "সংবাদমাধ্যম",
    allOutlets: "সব সংবাদমাধ্যম",
    searchOutletPlaceholder: "সংবাদমাধ্যম খুঁজুন...",
    searchCategoryPlaceholder: "বিষয় খুঁজুন...",
    presetVerifiedToday: "আজকের যাচাইকৃত",
    presetDistrictBlindspots: "জেলা ব্লাইন্ডস্পট",
    presetIntlCoverage: "আন্তর্জাতিক কভারেজ",
    presetBilingualCorroborated: "দ্বিভাষিক ৭০+",
    editorialPresetsLabel: "দ্রুত লেন্স:",
    nationalGeoConflictTitle:
      "জাতীয় পর্যায়ের খবরে জেলা বা উপজেলা নির্ধারিত থাকে না — এই দুটি ফিল্টার একসাথে দিলে শূন্য ফলাফল আসবে।",
    includeLocalizedPrecisionCta: "স্থানীয় অবস্থান যুক্ত করুন",
    clearLocationCta: "অবস্থান ফিল্টার মুছুন",
    advancedFiltersButtonLabel: "উন্নত ফিল্টার",
  },
  en: {
    brandTitle: "Aparajeyo News Intelligence",
    brandSubtitle: "Outlet Scope Provenance, Corroboration Index & Event Traceback",
    editionBadge: "Bangladesh • BST (Asia/Dhaka)",
    backToFeed: "Back to Intelligence Feed",
    searchPlaceholder: "Search stories, districts, outlets...",
    searchButton: "Search",
    resetFilters: "Reset filters",
    allDivisions: "All Divisions (8)",
    allDistricts: "All Districts (64)",
    allPrecisions: "All Precisions",
    allCategories: "All Categories",
    corrAll: "All Scores",
    corr50: "50+ Multi-Source",
    corr70: "70+ Corroborated",
    corr85: "85+ Broadly Confirmed",
    corrFilterLabel: "Corroboration",
    divisionLabel: "Division",
    districtLabel: "District",
    precisionLabel: "Location Precision",
    categoryLabel: "Category",
    dateLabel: "Date (BST)",
    travelAlertsOnly: "Travel Alerts Only",
    travelAlertBadge: "Travel Alert",
    nationalScope: "National Scope",
    resultsCount: "Clusters matched",
    noResultsTitle: "No news clusters found",
    noResultsBody: "No clustered incidents match your active filters or search query.",
    apiOfflineTitle: "News Intelligence API is currently offline",
    apiOfflineBody: "Start the FastAPI backend (localhost:8000) to stream live news clusters, corroboration breakdowns, and event tracebacks.",
    notFoundTitle: "Cluster not found",
    notFoundBody: "The requested story cluster does not exist or has been merged into another event.",
    fullStoryCta: "Full Story & Traceback",
    viewOnMap: "View on Map",
    viewNationalOnMap: "National Map Overlay",
    loadNextPage: "Load More Stories",
    corroborationLabel: "Corroboration Index",
    corrBroadlyConfirmed: "Broadly Confirmed",
    corrCorroborated: "Corroborated",
    corrMultiSource: "Multi-Source",
    corrSingleSource: "Single Source",
    originalSources: "Original Reports",
    syndicatedDuplicates: "Wire / Syndicated",
    scopeIntlShort: "Intl",
    scopeNationalShort: "National",
    scopeLocalShort: "Local",
    attributedSummaryTitle: "Attributed Intelligence Summary",
    attributedSummaryHint: "Click any [Outlet] citation chip to inspect supported claims and verbatim quotes.",
    claimsTitle: "Claim-Level Verbatim Evidence",
    claimsHint: "Select any claim to audit verbatim quotes, outlet scope, and original source links.",
    selectClaimPrompt: "Select a claim above or beside to inspect its verbatim source evidence.",
    verbatimQuoteLabel: "Verbatim Quote from Source",
    openOriginalArticle: "Open original article",
    allClaimsFilter: "Show all claims",
    filteredByOutlet: "Filtered by outlet:",
    eventTimeLabel: "Event Time",
    publishedTimeLabel: "First Reported",
    locationLabel: "Location",
    timelineTitle: "Event Evolution Timeline",
    timelineEmpty: "No revision snapshots recorded yet.",
    revisionLabel: "Revision",
    whatChangedLabel: "What Changed",
    showSnapshot: "Inspect snapshot",
    hideSnapshot: "Hide snapshot",
    wireAuditTitle: "Wire-Duplicate & Source Audit",
    wireAuditSubtitle: "Separates independent original reporting from collapsed wire copies excluded from Corroboration Index weighting.",
    originalReportingTab: "Original Reporting",
    wireDuplicatesTab: "Wire / Syndicated Duplicates",
    noOriginalArticles: "No original articles recorded.",
    noWireDuplicates: "No wire duplicates detected for this cluster.",
    duplicateOfLabel: "Duplicate of:",
    storyThreadTitle: "Multi-Day Story Thread",
    parentClusterLabel: "Parent / Preceding Event",
    followupClustersLabel: "Follow-Up Developments",
    noRelatedClusters: "No linked parent or follow-up clusters.",
    languageBn: "বাংলা",
    languageEn: "English",
    topTagline: "See every source behind every Bangladesh story",
    exploreMap: "Explore Map",
    openLiveMap: "Open Live Map",
    navBriefing: "Briefing",
    navNational: "National",
    navBlindspot: "Local Blindspot",
    navLocal: "Local",
    navTravelAlerts: "Travel Alerts",
    trendingTopics: "Trending Topics",
    intelligence: "Intelligence",
    dailyBriefing: "Daily Briefing",
    topNewsStories: "Top News Stories",
    blindspotTitle: "Local-Only Blindspot",
    blindspotExplainer: "Reported by district press, not yet picked up nationally.",
    viewBlindspotFeed: "View Blindspot Feed",
    dailyLocalNewsTitle: "Daily Local News",
    dailyLocalNewsBody: "Discover verified stories happening right in your district.",
    selectDistrictPlaceholder: "Choose a district...",
    searchDistrictPlaceholder: "Filter 64 districts...",
    setLocationCta: "Set Location",
    readMore: "Read More",
    latestPrefix: "Latest",
    newsSuffix: "News",
    blindspotsSuffix: "Blindspots",
    mapWatchTitle: "Live Map & Verification Watch",
    mapWatchBody: "Inspect time-sliced incident pins, travel alerts, and coverage scope directly on the interactive Bangladesh map.",
    latestNewsStories: "Latest News Stories",
    loadMoreStories: "Load More Stories",
    exploreTopicsDivisions: "Explore Topics & Divisions",
    sourcesWord: "sources",
    corroborationWord: "Corroboration",
    storiesWord: "stories",
    minRead: "3m read",
    andMore: "and more.",
    blindspotTag: "Local-Only",
    localFeedHeading: "Local & District Intelligence",
    blindspotFeedHeading: "Local-Only Blindspot — District Press Exclusive",
    filteredFeedHeading: "News Intelligence Feed",
    wireShort: "wire",
    keyTakeawaysTitle: "Key Takeaways",
    keyTakeawaysHint: "Click any [Outlet] citation chip to peek at its verbatim quote.",
    inlineEvidenceLabel: "Source Evidence Peek",
    viewAllEvidence: "Open full Claims & Evidence tab",
    tabCoverage: "Coverage & Framing",
    tabEvidence: "Claims & Evidence",
    tabTimeline: "Revision Timeline",
    coverageSearchPlaceholder: "Filter headlines or outlets...",
    filterAll: "All",
    filterOriginal: "Original",
    filterWire: "Wire Copy",
    allScopes: "All Scopes",
    allLanguages: "All Languages",
    sortByScope: "By Scope",
    sortChronological: "Chronological",
    showMoreArticles: "Show more articles",
    noMatchingArticles: "No articles match the active filters.",
    showAllRevisions: "Show all revisions",
    showMilestonesOnly: "Milestones only",
    milestonesSummary: "Showing milestone revisions",
    verbatimMatchesClaim: "Verbatim excerpt from source article",
    claimEvidenceHeading: "Supporting Verbatim Evidence",
    factSheetTitle: "Event Fact Sheet",
    coverageSpanLabel: "Coverage Span",
    languagesLabel: "Languages",
    credibilityTitle: "Corroboration & Coverage Scope",
    blindspotWarning: "Reported by district newsrooms; not yet picked up by national or international outlets.",
    blindspotEmptyTitle: "No local-only blindspot stories right now",
    blindspotEmptyBody: "All recent district-reported incidents have also been covered by national or international outlets.",
    copyCitationLabel: "Copy Citation",
    copiedLabel: "Copied",
    citeMarkdown: "Markdown Link",
    citeApa: "APA Citation",
    citeBibtex: "BibTeX Entry",
    citeBrief: "Plain Brief",
    verifiedBriefingTitle: "Top Corroborated Stories",
    seeAllVerified: "See all 70+",
    activeAlertsTitle: "Active Travel & Civic Alerts",
    viewAllAlerts: "View all alerts",
    verifiedStoriesStat: "Verified",
    travelAlertsStat: "Alerts",
    moreOutletsSuffix: "more",
    streamTabAll: "All Latest",
    streamTabVerified: "Multi-Source",
    streamTabLocal: "Local",
    streamTabBlindspot: "Local-Only",
    sortNewest: "Newest",
    sortHighestCorroboration: "Highest Corroboration",
    sortMostSources: "Most Sources",
    toggleFiltersLabel: "Filters",
    noStreamMatches: "No recent stories match this view.",
    showMoreInStream: "Show more",
    mediaPulseTitle: "Media Coverage Pulse",
    topActiveOutlets: "Most Active Outlets",
    divisionActivityTitle: "8-Division Activity",
    opinionDeskTitle: "Opinion, Analysis & Features",
    opinionDeskSubtitle: "Editorials, deep-dive analyses, and long-form features separated from breaking news.",
    categoryDesksTitle: "Topic Desks",
    regionalDeskTitle: "Bangladesh Regional Desk",
    regionalDeskSubtitle: "Select any of Bangladesh's 8 divisions to inspect its latest localized dispatches.",
    viewDivisionFeed: "All division stories",
    exploreDivisionMap: "View on Map",
    latestRevisionBadge: "Latest",
    newSourceAddedPrefix: "New source",
    initialSourcePrefix: "First source",
    linkedThreadCount: "Story Thread",
    showOlderRevisions: "Show older revisions",
    showLatestRevisions: "Show latest 5",
    leadCarouselLabel: "Lead dispatches carousel",
    prevLeadDispatch: "Previous lead dispatch",
    nextLeadDispatch: "Next lead dispatch",
    pauseAutoShuffle: "Pause auto-shuffle",
    resumeAutoShuffle: "Resume auto-shuffle",
    goToDispatchPrefix: "Go to lead dispatch",
    navOfficialAlerts: "Official Alerts",
    officialAlertsTitle: "Official Public-Safety Alerts",
    officialAlertsSubtitle:
      "Live hazard bulletins from BMD weather feeds, BAMIS agrometeorology advisories, and USGS seismic monitoring.",
    viewAllOfficialAlerts: "View all official alerts",
    highPriorityBadge: "High Priority",
    highPriorityOnlyLabel: "High Priority Only",
    allAlertCategories: "All Alert Categories",
    allAlertSeverities: "All Severities",
    affectedDistrictsLabel: "Affected Districts",
    issuedAtLabel: "Issued",
    expiresAtLabel: "Expires",
    agencyLabel: "Issuing Agency",
    safetyInstructionsLabel: "Safety Instructions",
    openOfficialSource: "Official Bulletin",
    viewAlertsOnMap: "View Alerts on Map",
    showAlertDetails: "Bulletin & Instructions",
    hideAlertDetails: "Hide details",
    noActiveAlertsTitle: "No active official alerts",
    noActiveAlertsBody: "No active official alerts match your current filters.",
    alertsApiUnavailableBody:
      "The Official Alerts endpoint (/api/v1/alerts) is not yet available on the connected News API instance.",
    activeAlertsStatLabel: "Active Alerts",
    highPriorityStatLabel: "High Priority",
    activeAgenciesStatLabel: "Issuing Agencies",
    moreDistrictsSuffix: "more",
    navDevelopingEvents: "Developing Events",
    developingEventsTitle: "Developing Events & Multi-Day Crises",
    developingEventsSubtitle:
      "Chronological dossiers tracking multi-day high-sensitivity crises and major national storylines across districts.",
    eventTierCrisis: "Sensitive Crisis",
    eventTierTrending: "Major Storyline",
    eventStatusDeveloping: "Developing",
    eventStatusMonitoring: "Monitoring",
    eventStatusResolved: "Resolved",
    eventStatusArchived: "Archived",
    eventPinnedLabel: "Pinned Spotlight",
    situationSoFarTitle: "Situation So Far",
    otherDevelopingEventsLabel: "Other Developing Events",
    openFullEventDossier: "Open Full Event Dossier",
    trackOnMap: "Track on Map",
    dayPrefix: "Day",
    daysSpanSuffix: "days tracked",
    updatesCountSuffix: "updates",
    allDevelopingEventsLink: "View all developing events",
    noDevelopingEventsTitle: "No developing events tracked",
    noDevelopingEventsBody:
      "No active or recent multi-day developing events match your current filter.",
    eventNotFoundTitle: "Developing event not found",
    eventNotFoundBody:
      "The requested multi-day event dossier does not exist or has been removed.",
    eventsApiUnavailableBody:
      "The Developing Events endpoint (/api/v1/news/events) is not yet available on the connected News API instance.",
    backToAllEvents: "Back to All Developing Events",
    partOfDevelopingEventLabel: "Part of a Developing Event",
    viewFullTimelineCta: "View full timeline",
    chronologicalTimelineTitle: "Day-by-Day Chronological Progression",
    oldestFirstLabel: "Oldest First (Day 1 →)",
    latestFirstLabel: "Latest First",
    inspectClusterTraceback: "Inspect Cluster Traceback",
    viewStepOnMap: "View Step on Map",
    affectedDistrictsHeading: "Affected Districts",
    spotlightBadgeLabel: "Primary Spotlight",
    activeTrackedSectionTitle: "Active Tracked Events",
    recentArchivedSectionTitle: "Recent Resolved & Archived Events (14d)",
    filterTierAll: "All Tiers",
    stepLabel: "Step",
    moreFiltersLabel: "More Filters",
    clearSearchLabel: "Clear search",
    localBlindspotQuick: "Local Blindspot",
    developingQuick: "Developing",
    timeWindowLabel: "Time Window (BST)",
    presetAllDates: "All",
    presetToday: "Today",
    preset24h: "24h",
    preset7d: "7d",
    preset30d: "30d",
    presetCustom: "Custom",
    fromDateLabel: "From",
    toDateLabel: "To",
    upazilaLabel: "Upazila / City Corp",
    allUpazilas: "All Upazilas",
    searchUpazilaPlaceholder: "Filter upazilas...",
    loadingOptions: "Loading...",
    noMatchingOptions: "No matches found",
    includeMentionedDistrictsLabel: "Include mentioned districts",
    sortLabel: "Sort",
    sortRelevance: "Relevance",
    sortOldest: "Oldest",
    contentTypeLabel: "Content Type",
    languageFilterLabel: "Language",
    langAll: "All",
    langBn: "বাংলা",
    langEn: "EN",
    langBilingual: "Bilingual BN+EN",
    minSourcesLabel: "Min Original Sources",
    sourcesAny: "Any",
    coverageScopeFilterLabel: "Coverage Scope",
    scopeFilterAll: "All",
    scopeFilterIntl: "International",
    scopeFilterNational: "National",
    scopeFilterLocal: "Local",
    scopeFilterLocalOnly: "Local-Only",
    outletsLabel: "Outlets",
    allOutlets: "All Outlets",
    searchOutletPlaceholder: "Filter outlets...",
    searchCategoryPlaceholder: "Filter categories...",
    presetVerifiedToday: "Verified Today",
    presetDistrictBlindspots: "District Blindspots",
    presetIntlCoverage: "Intl Coverage",
    presetBilingualCorroborated: "Bilingual 70+",
    editorialPresetsLabel: "Quick lenses:",
    nationalGeoConflictTitle:
      "National stories have no district or upazila — combining National precision with a location filter matches 0 stories.",
    includeLocalizedPrecisionCta: "Include Localized",
    clearLocationCta: "Clear Location",
    advancedFiltersButtonLabel: "Advanced Filters",
  },
};

export function getDictionary(locale: LanguageCode): Dictionary {
  return DICTIONARIES[locale];
}
