"""Pure deterministic matching over immutable file-type evidence."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP

from .file_type_evidence import EXTENSIONS

ALIASES = {
    "python": "python", "py": "python", ".py": "python",
    "typescript": "typescript", "ts": "typescript", ".ts": "typescript", ".tsx": "typescript",
    "javascript": "javascript", "js": "javascript", ".js": "javascript", ".mjs": "javascript", ".cjs": "javascript", ".jsx": "javascript",
    "java": "java", ".java": "java", "sql": "sql", ".sql": "sql",
    "html": "html", ".html": "html", "css": "css", ".css": "css",
}
SKILL_EXTENSIONS = {
    "python": (".py",), "typescript": (".ts", ".tsx"),
    "javascript": (".js", ".mjs", ".cjs", ".jsx"), "java": (".java",),
    "sql": (".sql",), "html": (".html",), "css": (".css",),
}


def canonical_skills(skills: list[str]) -> tuple[list[str], dict[str, str]]:
    output, raw_to_key = [], {}
    seen = set()
    for raw in skills:
        normalized = raw.strip().casefold()
        if not normalized:
            continue
        key = ALIASES.get(normalized, normalized)
        raw_to_key[raw] = key
        if key not in seen:
            seen.add(key)
            output.append(key)
    return output, raw_to_key


def calculate_fit(skills: list[str], evidence: dict | None) -> dict:
    requested, aliases = canonical_skills(skills)
    matched, no_observed, unverified = [], [], []
    if not requested:
        return {"fit": None, "matchedSkills": matched, "noObservedSkills": no_observed,
                "unverifiedSkills": unverified, "domainsUnverified": True,
                "canonicalSkills": requested}
    if evidence is None or evidence.get("status") != "available":
        unverified.extend(requested)
        return {"fit": None, "matchedSkills": matched, "noObservedSkills": no_observed,
                "unverifiedSkills": unverified, "domainsUnverified": True,
                "canonicalSkills": requested}
    counts = evidence["extensionCounts"]
    for skill in requested:
        extensions = SKILL_EXTENSIONS.get(skill)
        if extensions is None:
            unverified.append(skill)
        elif any(counts.get(extension, 0) > 0 for extension in extensions):
            matched.append(skill)
        else:
            no_observed.append(skill)
    value = (Decimal(len(matched)) * Decimal(100) / Decimal(len(requested))).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return {"fit": float(value), "matchedSkills": matched, "noObservedSkills": no_observed,
            "unverifiedSkills": unverified, "domainsUnverified": True,
            "canonicalSkills": requested}
