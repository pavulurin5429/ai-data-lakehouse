"""
LLM-powered Great Expectations suite generator.
Given a table profile, uses Ollama/LLM to generate a full GE suite JSON.
"""
import os
import json
import logging
import re
from typing import Optional
from langchain.prompts import PromptTemplate

from profiler import TableProfile, profile_to_llm_context

log = logging.getLogger(__name__)

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.1:8b")


EXPECTATION_PROMPT = PromptTemplate(
    input_variables=["table_profile", "domain"],
    template="""You are a senior data quality engineer. Given a table profile, generate a comprehensive Great Expectations suite.

TABLE PROFILE:
{table_profile}

DOMAIN: {domain}

Generate a Great Expectations expectation suite as a JSON array. Each item must have:
- "expectation_type": the GE expectation class name (e.g. "expect_column_values_to_not_be_null")
- "kwargs": the arguments dict for that expectation
- "meta": {{"rationale": "why this check matters"}}

Include ALL of these categories:
1. Schema: expect_table_columns_to_match_ordered_list, expect_table_column_count_to_equal
2. Completeness: expect_column_values_to_not_be_null for NOT NULL columns
3. Uniqueness: expect_column_values_to_be_unique for ID columns
4. Ranges: expect_column_values_to_be_between for numeric columns (use min/max from profile)
5. Formats: expect_column_values_to_match_regex for ID, date, code columns
6. Cardinality: expect_column_distinct_values_to_be_in_set for categorical columns
7. Row count: expect_table_row_count_to_be_between
8. Freshness: expect_column_max_to_be_between for timestamp columns
9. Statistical drift: expect_column_mean_to_be_between, expect_column_stdev_to_be_between
10. Business rules: domain-specific checks (e.g. amounts > 0 for financial, dates in valid range for claims)

Generate 15-25 expectations total. Return ONLY valid JSON array, no markdown, no explanation.

["""
)


def get_llm():
    from langchain_community.llms import Ollama
    return Ollama(
        base_url=OLLAMA_BASE_URL,
        model=OLLAMA_MODEL,
        temperature=0.1,
        num_predict=4096,
    )


def generate_suite(profile: TableProfile, domain: str) -> list[dict]:
    """Call LLM to generate a GE expectation suite from a table profile."""
    llm = get_llm()
    context = profile_to_llm_context(profile)

    prompt = EXPECTATION_PROMPT.format(table_profile=context, domain=domain)
    log.info(f"Generating GE suite for {profile.table_name} (domain={domain})")

    try:
        raw = "[" + llm.invoke(prompt)
        # Extract the JSON array from LLM output (may have trailing text)
        match = re.search(r'\[.*\]', raw, re.DOTALL)
        if match:
            expectations = json.loads(match.group())
        else:
            expectations = json.loads(raw)
    except Exception as e:
        log.warning(f"LLM generation failed ({e}). Falling back to rule-based generation.")
        expectations = _rule_based_fallback(profile)

    log.info(f"Generated {len(expectations)} expectations for {profile.table_name}")
    return expectations


def _rule_based_fallback(profile: TableProfile) -> list[dict]:
    """Deterministic fallback if LLM output can't be parsed."""
    expectations = [
        {
            "expectation_type": "expect_table_row_count_to_be_between",
            "kwargs": {"min_value": 1, "max_value": profile.row_count * 10},
            "meta": {"rationale": "table should not be empty or unreasonably large"},
        },
        {
            "expectation_type": "expect_table_column_count_to_equal",
            "kwargs": {"value": profile.column_count},
            "meta": {"rationale": "schema should not gain/lose columns unexpectedly"},
        },
    ]

    for col in profile.columns:
        # Null checks for low-null columns
        if col.null_pct < 1.0:
            expectations.append({
                "expectation_type": "expect_column_values_to_not_be_null",
                "kwargs": {"column": col.name},
                "meta": {"rationale": f"column has <1% nulls historically"},
            })

        # Unique checks for ID-like columns
        if col.is_unique or col.name.endswith("_id"):
            expectations.append({
                "expectation_type": "expect_column_values_to_be_unique",
                "kwargs": {"column": col.name},
                "meta": {"rationale": "ID column must be unique"},
            })

        # Range checks for numerics
        if col.mean_val is not None and col.min_val is not None:
            try:
                min_v = float(col.min_val) * 0.5
                max_v = float(col.max_val) * 2.0
                expectations.append({
                    "expectation_type": "expect_column_values_to_be_between",
                    "kwargs": {"column": col.name, "min_value": min_v, "max_value": max_v},
                    "meta": {"rationale": "value should stay within 2x historical range"},
                })
            except (ValueError, TypeError):
                pass

    return expectations


def save_suite(suite: list[dict], table_name: str, output_dir: str) -> str:
    """Persist a GE suite to disk in the standard GE JSON format."""
    os.makedirs(output_dir, exist_ok=True)
    suite_doc = {
        "expectation_suite_name": f"{table_name}_auto_suite",
        "data_asset_type": None,
        "expectations": suite,
        "meta": {
            "great_expectations_version": "0.18.x",
            "generated_by": "llm_auto_profiler",
        },
    }
    path = os.path.join(output_dir, f"{table_name}_suite.json")
    with open(path, "w") as f:
        json.dump(suite_doc, f, indent=2)
    log.info(f"Suite saved: {path}")
    return path
