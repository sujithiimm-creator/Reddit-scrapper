"""
Reddit Lead Intelligence Engine
================================
No Reddit API required. Uses public JSON endpoints + Google search operators.
Run: pip install requests beautifulsoup4 playwright anthropic pandas rich schedule
Then: playwright install chromium
"""

import time, json, csv, re, hashlib, os, schedule
from datetime import datetime, timedelta
from pathlib import Path
from dataclasses import dataclass, asdict, field
from typing import Optional
import requests
from bs4 import BeautifulSoup
import anthropic
import pandas as pd
from rich.console import Console
from rich.table import Table

console = Console()

# ─── CONFIG ───────────────────────────────────────────────────────────────────

SUBREDDITS = [
    "Entrepreneur", "SaaS", "smallbusiness", "startups", "marketing",
    "sales", "freelance", "agency", "sideproject", "growmybusiness",
    "Business_Ideas", "indiehackers", "content_marketing", "coldemail",
    "socialmedia", "webdev", "Entrepreneur", "digitalnomad"
]

KEYWORD_GROUPS = {
    "acquisition_pain": [
        "how do I get clients", "need customers", "struggling with sales",
        "how to get B2B clients", "need more clients", "customer acquisition",
        "how to find customers", "can't get clients", "no clients",
        "zero customers", "getting first users", "first 10 customers"
    ],
    "outreach_intent": [
        "cold outreach", "cold email", "email outreach", "outbound",
        "prospecting", "sales pipeline", "book meetings", "finding leads",
        "finding decision makers", "lead generation", "prospect list"
    ],
    "growth_struggle": [
        "organic isn't working", "trying to grow", "getting traction",
        "struggling to scale", "growth strategy", "can't grow",
        "marketing not working", "ads not working", "low conversion"
    ],
    "validation_signal": [
        "looking for beta users", "free beta access", "validate my startup",
        "looking for feedback", "MVP feedback", "first users", "launching my SaaS",
        "validate my idea", "looking for early adopters"
    ],
    "service_buyer": [
        "looking for agencies", "hire a freelancer", "looking for help with marketing",
        "need a marketer", "outsource marketing", "marketing agency",
        "looking for sales help", "hire outreach"
    ]
}

FOUNDER_SIGNALS = {
    "saas_founder": ["SaaS", "software", "app", "platform", "tool", "API", "B2B SaaS", "subscription"],
    "agency_owner": ["agency", "client work", "we offer", "our services", "retainer"],
    "freelancer": ["freelance", "solo", "independent", "contractor", "self-employed"],
    "startup_founder": ["startup", "founder", "co-founder", "building", "series", "seed", "YC"],
    "consultant": ["consulting", "consultant", "advisory", "strategy"],
    "local_business": ["local", "brick and mortar", "store", "shop", "location"],
}

OUTPUT_CSV = "reddit_leads.csv"
SEEN_HASH_FILE = "seen_posts.json"
ANTHROPIC_KEY = os.getenv("ANTHROPIC_API_KEY", "")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/html, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
}


# ─── DATA MODEL ───────────────────────────────────────────────────────────────

@dataclass
class Lead:
    post_id: str
    title: str
    subreddit: str
    author: str
    url: str
    score: int
    num_comments: int
    created_utc: float
    body: str
    keyword_group: str
    matched_keywords: list
    intent_score: int = 0
    founder_type: str = "unknown"
    ai_summary: str = ""
    reply_angle: str = ""
    contacted: bool = False
    scraped_at: str = field(default_factory=lambda: datetime.now().isoformat())

    @property
    def age_hours(self):
        return (time.time() - self.created_utc) / 3600

    @property
    def reddit_profile_url(self):
        return f"https://reddit.com/user/{self.author}"


# ─── SEEN POSTS DEDUP ─────────────────────────────────────────────────────────

class SeenPosts:
    def __init__(self, path=SEEN_HASH_FILE):
        self.path = Path(path)
        self.seen = set(json.loads(self.path.read_text())) if self.path.exists() else set()

    def has(self, post_id): return post_id in self.seen

    def add(self, post_id):
        self.seen.add(post_id)
        self.path.write_text(json.dumps(list(self.seen)))


# ─── SCRAPER (No API) ─────────────────────────────────────────────────────────

class RedditScraper:
    """
    Uses Reddit's public .json endpoints — no API key needed.
    Reddit serves these freely; they're just the normal page with ?format=json appended.
    Anti-blocking: random delays, rotating user agents, session reuse.
    """

    USER_AGENTS = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/119.0.0.0",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/118.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:109.0) Gecko/20100101 Firefox/121.0",
    ]

    def __init__(self):
        self.session = requests.Session()
        self._rotate_ua()

    def _rotate_ua(self):
        import random
        self.session.headers.update({
            **HEADERS,
            "User-Agent": random.choice(self.USER_AGENTS)
        })

    def _get(self, url, retries=3):
        for attempt in range(retries):
            try:
                self._rotate_ua()
                r = self.session.get(url, timeout=15)
                if r.status_code == 429:
                    wait = int(r.headers.get("Retry-After", 60))
                    console.print(f"[yellow]Rate limited. Waiting {wait}s...[/yellow]")
                    time.sleep(wait)
                    continue
                if r.status_code == 200:
                    return r
                time.sleep(5 * (attempt + 1))
            except Exception as e:
                console.print(f"[red]Request error: {e}[/red]")
                time.sleep(10)
        return None

    def search_subreddit(self, subreddit: str, query: str, sort="new", limit=25, time_filter="day") -> list[dict]:
        """
        Uses Reddit's public search JSON — no auth needed.
        URL pattern: reddit.com/r/{sub}/search.json?q={query}&sort={sort}&t={time}&limit={limit}&restrict_sr=1
        """
        url = (
            f"https://www.reddit.com/r/{subreddit}/search.json"
            f"?q={requests.utils.quote(query)}&sort={sort}&t={time_filter}"
            f"&limit={limit}&restrict_sr=1&raw_json=1"
        )
        r = self._get(url)
        if not r: return []
        try:
            data = r.json()
            posts = data.get("data", {}).get("children", [])
            return [p["data"] for p in posts if p.get("kind") == "t3"]
        except Exception as e:
            console.print(f"[red]Parse error for r/{subreddit}: {e}[/red]")
            return []

    def get_new_posts(self, subreddit: str, limit=50) -> list[dict]:
        """Grab latest posts from a subreddit — no search query needed."""
        url = f"https://www.reddit.com/r/{subreddit}/new.json?limit={limit}&raw_json=1"
        r = self._get(url)
        if not r: return []
        try:
            return [p["data"] for p in r.json()["data"]["children"] if p["kind"] == "t3"]
        except:
            return []

    def google_reddit_search(self, keywords: list[str], subreddits: list[str]) -> list[str]:
        """
        Uses Google's site:reddit.com operator to find posts.
        Returns a list of Reddit URLs found.
        This bypasses Reddit's own search limitations.
        Pattern: site:reddit.com/r/(sub1|sub2) "keyword phrase"
        """
        sub_filter = " OR ".join([f"site:reddit.com/r/{s}" for s in subreddits[:5]])
        kw = " OR ".join([f'"{k}"' for k in keywords[:3]])
        query = f'({sub_filter}) ({kw}) after:2024-01-01'

        url = f"https://www.google.com/search?q={requests.utils.quote(query)}&num=20&tbs=qdr:w"
        r = self._get(url)
        if not r: return []

        soup = BeautifulSoup(r.text, "html.parser")
        urls = []
        for a in soup.find_all("a", href=True):
            href = a["href"]
            if "reddit.com/r/" in href and "/comments/" in href:
                # Extract actual URL from Google redirect
                match = re.search(r'https://www\.reddit\.com/r/[^&"]+', href)
                if match:
                    urls.append(match.group())
        return list(set(urls))


# ─── INTENT SCORER ────────────────────────────────────────────────────────────

class IntentScorer:
    """
    Rule-based scoring before AI enrichment (to save API calls).
    Score 0-100 based on text signals.
    """

    HIGH_INTENT_PHRASES = [
        "need help", "looking for", "willing to pay", "budget",
        "hire", "agency", "consultant", "outsource", "can't figure out",
        "desperate", "tried everything", "nothing works", "revenue",
        "paying customers", "conversion rate", "churn", "pipeline"
    ]

    LOW_INTENT_PHRASES = [
        "just curious", "hypothetically", "for a class", "student",
        "research", "thesis", "survey", "academic"
    ]

    RECENCY_BONUS = {2: 30, 6: 25, 12: 20, 24: 15}  # hours: bonus

    def score(self, lead: Lead) -> int:
        text = (lead.title + " " + lead.body).lower()
        score = 0

        # Keyword group weight
        group_weights = {
            "service_buyer": 30, "outreach_intent": 25,
            "acquisition_pain": 20, "growth_struggle": 15, "validation_signal": 10
        }
        score += group_weights.get(lead.keyword_group, 10)

        # Matched keyword density
        score += min(len(lead.matched_keywords) * 5, 20)

        # High intent phrases
        for phrase in self.HIGH_INTENT_PHRASES:
            if phrase in text:
                score += 3

        # Penalize low intent
        for phrase in self.LOW_INTENT_PHRASES:
            if phrase in text:
                score -= 10

        # Recency bonus
        for hours, bonus in self.RECENCY_BONUS.items():
            if lead.age_hours <= hours:
                score += bonus
                break

        # Engagement (comments signal real interest)
        if lead.num_comments >= 5: score += 5
        if lead.num_comments >= 15: score += 10

        # Upvotes indicate visibility
        if lead.score >= 10: score += 5
        if lead.score >= 50: score += 10

        # Body length (longer = more genuine)
        if len(lead.body) > 200: score += 5
        if len(lead.body) > 500: score += 10

        return max(0, min(score, 100))

    def detect_founder_type(self, lead: Lead) -> str:
        text = (lead.title + " " + lead.body).lower()
        scores = {}
        for ftype, signals in FOUNDER_SIGNALS.items():
            scores[ftype] = sum(1 for s in signals if s.lower() in text)
        best = max(scores, key=scores.get)
        return best if scores[best] > 0 else "unknown"


# ─── AI ENRICHMENT (Claude) ───────────────────────────────────────────────────

class AIEnricher:
    """
    Uses Claude to generate personalized reply angles and summaries.
    Only runs on leads with intent_score >= 50 to conserve API calls.
    """

    SYSTEM = """You are a lead qualification expert for a B2B cold outreach and lead generation agency.
Analyze Reddit posts and generate:
1. A 1-sentence summary of the person's problem
2. A specific, non-generic reply angle (what unique angle would make them respond)
3. Confidence that they'd buy lead gen / cold outreach services (1-10)

Respond ONLY in JSON: {"summary": "...", "reply_angle": "...", "buy_confidence": 7}
The reply_angle must be specific to their exact situation, mentioning their industry/product/pain."""

    def __init__(self):
        self.client = anthropic.Anthropic(api_key=ANTHROPIC_KEY) if ANTHROPIC_KEY else None

    def enrich(self, lead: Lead) -> Lead:
        if not self.client:
            lead.ai_summary = "AI enrichment disabled (no API key)"
            lead.reply_angle = "Review post manually"
            return lead

        prompt = f"""
Subreddit: r/{lead.subreddit}
Title: {lead.title}
Body: {lead.body[:800]}
Author karma context: unknown
Posted: {lead.age_hours:.0f} hours ago
"""
        try:
            msg = self.client.messages.create(
                model="claude-sonnet-4-20250514",
                max_tokens=300,
                system=self.SYSTEM,
                messages=[{"role": "user", "content": prompt}]
            )
            data = json.loads(msg.content[0].text)
            lead.ai_summary = data.get("summary", "")
            lead.reply_angle = data.get("reply_angle", "")
        except Exception as e:
            lead.ai_summary = "Parse error"
            lead.reply_angle = str(e)
        return lead


# ─── KEYWORD MATCHER ──────────────────────────────────────────────────────────

def match_keywords(text: str) -> tuple[str, list[str]]:
    """Returns (best_group, matched_keywords)"""
    text_lower = text.lower()
    matches = {}
    for group, keywords in KEYWORD_GROUPS.items():
        found = [kw for kw in keywords if kw.lower() in text_lower]
        if found:
            matches[group] = found
    if not matches:
        return "", []
    best_group = max(matches, key=lambda g: len(matches[g]))
    return best_group, matches[best_group]


# ─── CSV EXPORTER ─────────────────────────────────────────────────────────────

class LeadExporter:
    def __init__(self, path=OUTPUT_CSV):
        self.path = Path(path)
        self.fieldnames = [
            "intent_score", "founder_type", "title", "subreddit", "author",
            "url", "reddit_profile_url", "score", "num_comments", "age_hours",
            "keyword_group", "matched_keywords", "ai_summary", "reply_angle",
            "body_snippet", "scraped_at", "contacted"
        ]

    def export(self, leads: list[Lead]):
        rows = []
        for lead in leads:
            row = asdict(lead)
            row["age_hours"] = f"{lead.age_hours:.1f}"
            row["matched_keywords"] = ", ".join(lead.matched_keywords)
            row["body_snippet"] = lead.body[:200].replace("\n", " ")
            row["reddit_profile_url"] = lead.reddit_profile_url
            rows.append({k: row.get(k, "") for k in self.fieldnames})

        df = pd.DataFrame(rows)
        if self.path.exists():
            existing = pd.read_csv(self.path)
            df = pd.concat([existing, df]).drop_duplicates(subset=["url"])

        df = df.sort_values("intent_score", ascending=False)
        df.to_csv(self.path, index=False)
        console.print(f"[green]✓ Exported {len(rows)} leads → {self.path}[/green]")


# ─── MAIN ENGINE ──────────────────────────────────────────────────────────────

class RedditLeadEngine:

    def __init__(self):
        self.scraper = RedditScraper()
        self.scorer = IntentScorer()
        self.enricher = AIEnricher()
        self.exporter = LeadExporter()
        self.seen = SeenPosts()
        self.leads_buffer: list[Lead] = []

    def process_post(self, post: dict, keyword_group: str, matched_kws: list[str]) -> Optional[Lead]:
        post_id = post.get("id", "")
        if self.seen.has(post_id):
            return None

        title = post.get("title", "")
        body = post.get("selftext", "") or ""

        if body in ("[deleted]", "[removed]"):
            return None

        # Hard 24-hour filter — drop anything older than 24h
        if (time.time() - post.get("created_utc", 0)) > 86400:
            return None

        # Re-check keywords on title+body (some come from broad new.json scan)
        combined = title + " " + body
        if not keyword_group:
            keyword_group, matched_kws = match_keywords(combined)
        if not keyword_group:
            return None

        lead = Lead(
            post_id=post_id,
            title=title,
            subreddit=post.get("subreddit", ""),
            author=post.get("author", "[deleted]"),
            url=f"https://reddit.com{post.get('permalink', '')}",
            score=post.get("score", 0),
            num_comments=post.get("num_comments", 0),
            created_utc=post.get("created_utc", time.time()),
            body=body,
            keyword_group=keyword_group,
            matched_keywords=matched_kws,
        )

        lead.intent_score = self.scorer.score(lead)
        lead.founder_type = self.scorer.detect_founder_type(lead)

        # Only AI-enrich high-intent leads
        if lead.intent_score >= 50:
            lead = self.enricher.enrich(lead)
            time.sleep(1)  # Rate limit AI calls

        self.seen.add(post_id)
        return lead

    def scan_subreddit_keywords(self, subreddit: str):
        """Search each keyword group in a subreddit."""
        for group, keywords in KEYWORD_GROUPS.items():
            # Pick 2 representative keywords per group
            for kw in keywords[:2]:
                posts = self.scraper.search_subreddit(subreddit, kw, sort="new", time_filter="day")
                for post in posts:
                    combined = post.get("title", "") + " " + post.get("selftext", "")
                    _, matched = match_keywords(combined)
                    if not matched:
                        matched = [kw]  # at minimum the search kw matched
                    lead = self.process_post(post, group, matched)
                    if lead:
                        self.leads_buffer.append(lead)
                        self._print_lead(lead)
                time.sleep(2)  # Be a good citizen — 2s between requests

    def scan_new_posts(self, subreddit: str):
        """Scan raw new posts and keyword-match locally."""
        posts = self.scraper.get_new_posts(subreddit, limit=50)
        for post in posts:
            combined = post.get("title", "") + " " + post.get("selftext", "")
            group, matched = match_keywords(combined)
            if group:
                lead = self.process_post(post, group, matched)
                if lead:
                    self.leads_buffer.append(lead)
                    self._print_lead(lead)
        time.sleep(3)

    def run_full_scan(self):
        console.print(f"\n[bold cyan]🔍 Starting Reddit Lead Scan — {datetime.now().strftime('%H:%M:%S')}[/bold cyan]\n")
        for sub in SUBREDDITS:
            console.print(f"[blue]Scanning r/{sub}...[/blue]")
            self.scan_new_posts(sub)
            self.scan_subreddit_keywords(sub)
            time.sleep(5)  # Delay between subreddits

        if self.leads_buffer:
            self.exporter.export(self.leads_buffer)
            self._print_summary()
            self.leads_buffer = []

    def _print_lead(self, lead: Lead):
        color = "green" if lead.intent_score >= 70 else "yellow" if lead.intent_score >= 40 else "white"
        console.print(
            f"[{color}]Score {lead.intent_score:3d}[/{color}] | "
            f"[dim]{lead.founder_type:15s}[/dim] | "
            f"r/{lead.subreddit:20s} | {lead.title[:60]}"
        )

    def _print_summary(self):
        high = [l for l in self.leads_buffer if l.intent_score >= 70]
        mid = [l for l in self.leads_buffer if 40 <= l.intent_score < 70]
        console.print(f"\n[bold]Scan complete: {len(self.leads_buffer)} leads "
                      f"({len(high)} high-intent, {len(mid)} mid)[/bold]")

    def run_scheduled(self, interval_hours=6):
        """Run continuously every N hours."""
        console.print(f"[green]Scheduler started — scanning every {interval_hours}h[/green]")
        self.run_full_scan()
        schedule.every(interval_hours).hours.do(self.run_full_scan)
        while True:
            schedule.run_pending()
            time.sleep(60)


# ─── ENTRY POINT ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys
    engine = RedditLeadEngine()

    if "--once" in sys.argv:
        engine.run_full_scan()
    elif "--schedule" in sys.argv:
        hours = int(sys.argv[sys.argv.index("--schedule") + 1]) if len(sys.argv) > 2 else 6
        engine.run_scheduled(interval_hours=hours)
    else:
        engine.run_full_scan()

