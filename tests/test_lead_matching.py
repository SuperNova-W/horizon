from pipeline.ranking.lead_matching import calculate_fit, canonical_skills


def test_aliases_deduplicate_before_equal_weight_fit_and_unknown_remains_denominator():
    skills, aliases = canonical_skills(["Python", "py", "typescript", "future framework"])
    assert skills == ["python", "typescript", "future framework"]
    assert aliases["py"] == "python"
    result = calculate_fit(["Python", "py", "typescript", "future framework"], {
        "status": "available", "extensionCounts": {".py": 2, ".tsx": 1},
    })
    assert result["fit"] == 66.7
    assert result["matchedSkills"] == ["python", "typescript"]
    assert result["unverifiedSkills"] == ["future framework"]


def test_zero_unavailable_and_empty_are_distinct():
    zero = calculate_fit(["sql"], {"status": "available", "extensionCounts": {}})
    unavailable = calculate_fit(["sql"], {"status": "unavailable", "extensionCounts": {}})
    empty = calculate_fit([], {"status": "available", "extensionCounts": {".sql": 2}})
    assert zero["fit"] == 0
    assert unavailable["fit"] is None
    assert unavailable["unverifiedSkills"] == ["sql"]
    assert unavailable["noObservedSkills"] == []
    assert empty["fit"] is None


def test_one_decimal_uses_half_up():
    result = calculate_fit(["python", "typescript", "javascript", "sql", "java", "css"], {
        "status": "available", "extensionCounts": {".py": 1},
    })
    assert result["fit"] == 16.7
