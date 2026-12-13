package bench

// Word lists for the synthetic corpus. Each list is ordered roughly from
// most to least frequent: the generator samples them with a Zipf-like
// distribution, so the first words are common and the last ones rare, and
// BM25 sees realistic term statistics.

// commonWords are function words and everyday words found in every kind of
// document.
var commonWords = []string{
	"the", "to", "and", "a", "of", "we", "is", "in", "for", "that", "it", "on", "this", "with", "be",
	"i", "you", "are", "will", "can", "have", "as", "at", "our", "not", "from", "so", "if", "but",
	"by", "or", "all", "they", "was", "should", "about", "just", "need", "more", "what", "when",
	"there", "would", "up", "out", "been", "one", "also", "some", "any", "into", "than", "then",
	"them", "these", "other", "after", "before", "over", "only", "new", "how", "now", "next",
	"still", "please", "thanks", "sure", "think", "know", "make", "get", "look", "see", "going",
	"work", "time", "week", "today", "tomorrow", "yesterday", "already", "again", "here", "which",
	"who", "where", "why", "because", "while", "since", "until", "both", "each", "few", "most",
	"many", "much", "very", "well", "good", "great", "right", "back", "first", "last", "same",
	"able", "maybe", "probably", "actually", "really", "quick", "small", "large", "early", "late",
	"help", "let", "take", "give", "keep", "start", "finish", "move", "check", "share", "send",
	"follow", "agree", "decide", "confirm", "discuss", "mention", "note", "remember", "expect",
}

// businessWords are common workplace words shared by every topic.
var businessWords = []string{
	"team", "project", "customer", "plan", "update", "review", "meeting", "issue", "process",
	"request", "quarter", "goal", "status", "owner", "priority", "feedback", "decision", "document",
	"report", "deadline", "approval", "draft", "proposal", "risk", "scope", "estimate", "summary",
	"action", "item", "context", "question", "answer", "problem", "solution", "option", "change",
	"result", "impact", "progress", "target", "objective", "initiative", "stakeholder", "partner",
	"manager", "lead", "director", "company", "department", "org", "office", "remote", "call",
	"sync", "standup", "offsite", "workshop", "agenda", "notes", "slides", "deck", "template",
	"spreadsheet", "tracker", "board", "ticket", "thread", "channel", "email", "calendar", "invite",
	"link", "folder", "version", "comment", "edit", "requirement", "dependency", "blocker", "handoff",
	"followup", "kickoff", "retro", "planning", "alignment", "visibility", "ownership", "tradeoff",
	"assumption", "baseline", "benchmark", "milestone", "phase", "track", "workstream", "pilot",
	"experiment", "hypothesis", "learning", "insight", "trend", "growth", "efficiency", "quality",
	"reliability", "capacity", "coverage", "consistency", "standard", "guideline", "framework",
	"checklist", "runbook", "playbook", "procedure", "workflow", "automation", "integration",
	"platform", "tooling", "system", "environment", "region", "market", "segment", "channel",
	"vendor", "supplier", "contractor", "consultant", "agency", "client", "account", "portfolio",
}

// topic is a department with its own vocabulary and kinds of project.
type topic struct {
	Name  string
	Words []string
	// Nouns name a project of this topic, after its codename.
	Nouns []string
}

var topics = []topic{
	{"engineering", []string{
		"deploy", "service", "cluster", "database", "endpoint", "build", "test", "cache", "queue",
		"replica", "shard", "query", "timeout", "retry", "memory", "cpu", "node", "pod", "container",
		"kubernetes", "terraform", "gateway", "api", "sdk", "library", "branch", "merge", "commit",
		"staging", "production", "config", "flag", "logging", "tracing", "alert", "dashboard",
		"throughput", "backend", "frontend", "mobile", "schema", "index", "worker", "cron", "batch",
		"stream", "kafka", "postgres", "redis", "lambda", "bucket", "cdn", "dns", "certificate",
		"proxy", "loadbalancer", "autoscaling", "canary", "hotfix", "linter", "compiler", "monorepo",
	}, []string{"service", "pipeline", "platform", "cluster", "api"}},
	{"sales", []string{
		"pipeline", "prospect", "deal", "quota", "territory", "upsell", "proposal", "procurement",
		"champion", "demo", "forecast", "opportunity", "lead", "enterprise", "seat", "license",
		"invoice", "crm", "salesforce", "outbound", "inbound", "discovery", "qualification",
		"objection", "competitor", "closing", "commission", "bookings", "arr", "acv", "logo",
		"expansion", "trial", "poc", "rfp", "sow", "msa", "signature", "legal", "budget", "buyer",
		"economic", "decision", "maker", "sequence", "cadence", "prospecting", "meddic", "stage",
	}, []string{"account", "deal", "opportunity", "renewal", "expansion"}},
	{"support", []string{
		"ticket", "escalation", "refund", "workaround", "sla", "response", "macro", "queue",
		"severity", "bug", "crash", "login", "password", "reset", "billing", "chargeback", "chat",
		"satisfaction", "csat", "backlog", "triage", "agent", "tier", "zendesk", "intercom",
		"article", "helpcenter", "reproduce", "screenshot", "browser", "android", "ios", "error",
		"message", "sync", "export", "import", "notification", "integration", "webhook", "outage",
		"degraded", "status", "page", "apology", "credit", "goodwill", "churn", "risk", "nps",
	}, []string{"queue", "escalation", "account", "integration", "workflow"}},
	{"hr", []string{
		"hiring", "candidate", "interview", "offer", "payroll", "benefits", "leave", "vacation",
		"promotion", "compensation", "equity", "recruiter", "headcount", "handbook", "training",
		"relocation", "visa", "parental", "wellness", "stipend", "referral", "sourcing", "loop",
		"scorecard", "calibration", "ladder", "level", "band", "salary", "bonus", "review",
		"cycle", "engagement", "survey", "attrition", "exit", "offboarding", "background",
		"check", "i9", "insurance", "dental", "vision", "401k", "pto", "holiday", "manager",
		"coaching", "mentorship", "diversity", "inclusion",
	}, []string{"program", "cycle", "initiative", "policy", "search"}},
	{"finance", []string{
		"invoice", "expense", "reimbursement", "ledger", "audit", "accrual", "revenue", "margin",
		"cash", "payment", "tax", "reconciliation", "close", "spend", "purchase", "order",
		"depreciation", "capex", "opex", "gaap", "journal", "entry", "receivable", "payable",
		"netsuite", "treasury", "runway", "burn", "variance", "actuals", "plan", "fiscal",
		"quarter", "board", "deck", "model", "cogs", "gross", "ebitda", "billing", "collections",
		"dunning", "card", "corporate", "approval", "threshold", "policy", "travel", "per", "diem",
	}, []string{"close", "audit", "model", "program", "budget"}},
	{"marketing", []string{
		"campaign", "brand", "webinar", "newsletter", "seo", "content", "blog", "audience",
		"conversion", "funnel", "landing", "ads", "attribution", "event", "booth", "persona",
		"messaging", "analytics", "social", "influencer", "linkedin", "twitter", "email",
		"nurture", "mql", "sql", "lead", "scoring", "hubspot", "utm", "keyword", "ranking",
		"backlink", "copy", "creative", "design", "video", "podcast", "case", "study", "ebook",
		"whitepaper", "press", "release", "pr", "analyst", "launch", "positioning", "tagline",
	}, []string{"campaign", "launch", "rebrand", "event", "site"}},
	{"legal", []string{
		"contract", "nda", "clause", "liability", "indemnity", "compliance", "gdpr", "privacy",
		"subpoena", "trademark", "patent", "counsel", "redline", "amendment", "jurisdiction",
		"dpa", "regulator", "litigation", "settlement", "dispute", "arbitration", "warranty",
		"termination", "assignment", "governing", "law", "soc2", "iso", "hipaa", "ccpa",
		"consent", "cookie", "subprocessor", "breach", "notification", "lawsuit", "filing",
		"entity", "incorporation", "board", "resolution", "minutes", "esign", "docusign",
		"counterparty", "exhibit", "schedule", "addendum", "obligation",
	}, []string{"agreement", "matter", "program", "review", "filing"}},
	{"product", []string{
		"roadmap", "feature", "spec", "prototype", "user", "research", "interview", "metric",
		"rollout", "beta", "backlog", "sprint", "epic", "story", "design", "mockup", "figma",
		"onboarding", "activation", "churn", "engagement", "cohort", "funnel", "dashboard",
		"amplitude", "experiment", "variant", "control", "significance", "persona", "journey",
		"wireframe", "usability", "accessibility", "localization", "pricing", "packaging", "tier",
		"freemium", "paywall", "trial", "nps", "jobs", "outcome", "okr", "prd", "requirements",
		"discovery", "validation", "launch",
	}, []string{"feature", "launch", "experiment", "redesign", "app"}},
}

// aspect is something a project has a document about. Its query templates
// name the project with {e} and ask in other words than the document's.
type aspect struct {
	Name    []string // words in the document's title and named queries
	Terms   []string // words the document repeats
	Queries []string // paraphrasing templates; {e} is the project
}

var aspects = []aspect{
	{[]string{"rollback", "plan"}, []string{"rollback", "revert", "previous", "version", "restore"},
		[]string{"how do we undo a bad {e} deploy and restore the previous version", "steps to revert {e} if something breaks"}},
	{[]string{"launch", "timeline"}, []string{"launch", "timeline", "milestone", "schedule", "date"},
		[]string{"when is {e} going live", "what is the ship date for {e}"}},
	{[]string{"budget"}, []string{"budget", "spend", "cost", "allocation", "dollars"},
		[]string{"how much money is set aside for {e}", "what will {e} cost us this year"}},
	{[]string{"oncall", "owner"}, []string{"owner", "oncall", "escalation", "contact", "rotation"},
		[]string{"who should i page about {e}", "who is responsible for {e} escalations"}},
	{[]string{"pricing"}, []string{"pricing", "tier", "discount", "price", "list"},
		[]string{"how much do we charge for {e}", "what discount can we give on {e}"}},
	{[]string{"security", "review"}, []string{"security", "threat", "vulnerability", "pentest", "findings"},
		[]string{"did {e} pass the security assessment", "open vulnerabilities found in {e}"}},
	{[]string{"incident", "postmortem"}, []string{"incident", "postmortem", "outage", "cause", "remediation"},
		[]string{"why did {e} go down", "root cause of the {e} outage"}},
	{[]string{"onboarding", "guide"}, []string{"onboarding", "setup", "access", "checklist", "newcomer"},
		[]string{"how do new people get started on {e}", "setup checklist for joining {e}"}},
	{[]string{"contract", "renewal"}, []string{"renewal", "contract", "term", "notice", "expiry"},
		[]string{"when does the {e} agreement expire", "renewing the {e} contract"}},
	{[]string{"performance", "regression"}, []string{"performance", "latency", "regression", "slow", "benchmark"},
		[]string{"why is {e} so slow", "{e} got slower after the last change"}},
	{[]string{"data", "retention"}, []string{"retention", "deletion", "archive", "days", "records"},
		[]string{"how long do we keep {e} records", "when is {e} data deleted"}},
	{[]string{"migration", "steps"}, []string{"migration", "cutover", "legacy", "steps", "move"},
		[]string{"how do we move {e} off the old system", "{e} cutover checklist"}},
	{[]string{"hiring", "plan"}, []string{"hiring", "headcount", "roles", "recruiting", "candidates"},
		[]string{"how many people are we adding to {e}", "open roles for {e}"}},
	{[]string{"customer", "feedback"}, []string{"feedback", "complaints", "survey", "requests", "customers"},
		[]string{"what are users saying about {e}", "top complaints about {e}"}},
	{[]string{"access", "permissions"}, []string{"access", "permissions", "admin", "grant", "role"},
		[]string{"how do i get admin rights to {e}", "who can grant {e} access"}},
	{[]string{"vendor", "selection"}, []string{"vendor", "selection", "evaluation", "shortlist", "criteria"},
		[]string{"which supplier did we choose for {e}", "comparing providers for {e}"}},
}

var firstNames = []string{
	"alex", "sam", "jordan", "taylor", "morgan", "casey", "riley", "jamie", "avery", "quinn",
	"drew", "robin", "kai", "noor", "priya", "mateo", "lena", "omar", "yuki", "ines", "tomas",
	"amara", "chen", "dana", "eli", "farah", "gus", "hana", "ivan", "jun", "kofi", "lila",
	"milo", "nia", "oren", "pia", "rafa", "sana", "theo", "uma", "vera", "wren", "yara", "zane",
}

var lastNames = []string{
	"smith", "garcia", "kim", "nguyen", "patel", "mueller", "rossi", "silva", "cohen", "okafor",
	"tanaka", "larsen", "novak", "haddad", "fischer", "moreau", "lopez", "walsh", "reyes", "berg",
	"ito", "khan", "diaz", "costa", "singh", "park", "ward", "hale", "brooks", "fox",
}

// Syllables for made-up words. Codenames use only syllables with x, z or
// q, and ordinary rare words none, so a codename never appears by chance.
var (
	tailSyllables = []string{
		"ka", "lo", "mi", "re", "su", "ta", "ne", "vo", "ri", "da", "pe", "lu", "ho", "bi", "fa",
		"go", "ce", "mu", "sa", "te", "vi", "no", "ra", "le", "di", "po", "ma", "tu", "ke", "ba",
		"nor", "dal", "ven", "sil", "mar", "tor", "bel", "kin", "lom", "ras",
	}
	codeSyllables = []string{
		"zar", "vex", "qui", "zo", "xan", "quo", "zel", "nix", "rox", "zu", "qua", "lex", "zin",
		"mox", "zey", "tix", "quel", "zor", "dax", "zim", "pyx", "qir", "zav", "kex", "zol",
		"vaz", "jex", "qen", "zub", "fex",
	}
)
