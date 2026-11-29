"""Event types an article can be tagged with, and the hand labels that teach them."""

import os

OTHER_EVENT = "other"

# The rule each hand label follows. A title takes the type of its underlying event,
# e.g. a price move caused by a downgrade is analyst_rating.
EVENT_DEFINITIONS = {
    "earnings_guidance": "Results, guidance, earnings previews, dates and call transcripts",
    "analyst_rating": "Rating changes, price targets, Zacks Rank moves, analyst forecasts",
    "merger_acquisition": "Acquisitions, mergers, divestitures, takeover talk and their votes",
    "fda_clinical": "Drug approvals, regulatory opinions, clinical trial data and setbacks",
    "offering_dilution": "Share, debt and IPO offerings, placements, funding rounds, loans",
    "buyback_insider": "Buybacks, insider trades, holdings disclosures, fund stake changes",
    "dividend": "Dividends and distributions, and pieces about dividend stocks",
    "contract_partnership": "Contracts won, partnerships, supply, licensing and sponsorship deals",
    "legal_class_action": "Lawsuits, law-firm investigations, fines and regulatory probes",
    "executive_change": "Executive and board appointments and departures",
    "price_move": "Why a stock moved, and daily moves against the market",
    "market_update": "Index, macro, policy, commodity and sector news",
    "market_report": "Industry market-size and research reports",
    "opinion_listicle": "Buy/sell opinions, stock picks, comparisons and long-term outlooks",
    OTHER_EVENT: "Product launches, awards, meetings, compliance notices and anything else",
}

# Every value News.event_type can hold.
EVENT_TYPES = tuple(EVENT_DEFINITIONS)

# Hand-labelled articles (news_id, event_type, title, body) the classifier learns from.
LABELS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "news_event_labels.csv")
