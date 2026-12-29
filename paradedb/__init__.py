"""ParadeDB integration for Django ORM."""

from __future__ import annotations

from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from typing import Any

try:
    __version__ = version("django-paradedb")
except PackageNotFoundError:
    __version__ = "0+unknown"

__all__ = [
    "Agg",
    "All",
    "Boost",
    "CombineAgg",
    "Const",
    "CosineDistance",
    "DisMax",
    "Exists",
    "Expand",
    "Fuzzy",
    "FuzzyTerm",
    "IndexExpression",
    "InnerProduct",
    "L2Distance",
    "MatchAll",
    "MatchAny",
    "MoreLikeThis",
    "ParadeDB",
    "ParadeDBIndex",
    "ParadeDBManager",
    "ParadeDBQuerySet",
    "Parse",
    "PgVectorField",
    "Phrase",
    "PhrasePrefix",
    "ProxNot",
    "ProxRegex",
    "Proximity",
    "RangeRelation",
    "RangeTerm",
    "RangeType",
    "Regex",
    "RegexPhrase",
    "Score",
    "ScoreExplanation",
    "Slop",
    "Snippet",
    "SnippetPositions",
    "Snippets",
    "Term",
    "TermSet",
    "Tokenized",
    "Tokenizer",
    "VectorField",
    "paradedb_index_created_at",
    "paradedb_index_segments",
    "paradedb_indexes",
    "paradedb_synonym_expansion",
    "paradedb_vector_config",
    "paradedb_vector_estimator_info",
    "paradedb_vector_info",
    "paradedb_verify_all_indexes",
    "paradedb_verify_index",
]

_EXPORTS: dict[str, tuple[str, str]] = {
    "paradedb_vector_estimator_info": (
        "paradedb.functions",
        "paradedb_vector_estimator_info",
    ),
    "paradedb_vector_config": ("paradedb.functions", "paradedb_vector_config"),
    "paradedb_vector_info": ("paradedb.functions", "paradedb_vector_info"),
    "Agg": ("paradedb.functions", "Agg"),
    "CombineAgg": ("paradedb.functions", "CombineAgg"),
    "Score": ("paradedb.functions", "Score"),
    "ScoreExplanation": ("paradedb.functions", "ScoreExplanation"),
    "Snippet": ("paradedb.functions", "Snippet"),
    "SnippetPositions": ("paradedb.functions", "SnippetPositions"),
    "Snippets": ("paradedb.functions", "Snippets"),
    "paradedb_index_created_at": ("paradedb.functions", "paradedb_index_created_at"),
    "paradedb_index_segments": ("paradedb.functions", "paradedb_index_segments"),
    "paradedb_indexes": ("paradedb.functions", "paradedb_indexes"),
    "paradedb_synonym_expansion": ("paradedb.functions", "paradedb_synonym_expansion"),
    "paradedb_verify_all_indexes": (
        "paradedb.functions",
        "paradedb_verify_all_indexes",
    ),
    "paradedb_verify_index": ("paradedb.functions", "paradedb_verify_index"),
    "IndexExpression": ("paradedb.indexes", "IndexExpression"),
    "ParadeDBIndex": ("paradedb.indexes", "ParadeDBIndex"),
    "CosineDistance": ("paradedb.vector", "CosineDistance"),
    "InnerProduct": ("paradedb.vector", "InnerProduct"),
    "L2Distance": ("paradedb.vector", "L2Distance"),
    "PgVectorField": ("paradedb.vector", "PgVectorField"),
    "VectorField": ("paradedb.vector", "VectorField"),
    "ParadeDBManager": ("paradedb.queryset", "ParadeDBManager"),
    "ParadeDBQuerySet": ("paradedb.queryset", "ParadeDBQuerySet"),
    "All": ("paradedb.search", "All"),
    "DisMax": ("paradedb.search", "DisMax"),
    "Boost": ("paradedb.search", "Boost"),
    "Const": ("paradedb.search", "Const"),
    "Exists": ("paradedb.search", "Exists"),
    "Expand": ("paradedb.search", "Expand"),
    "Fuzzy": ("paradedb.search", "Fuzzy"),
    "FuzzyTerm": ("paradedb.search", "FuzzyTerm"),
    "MatchAll": ("paradedb.search", "MatchAll"),
    "MatchAny": ("paradedb.search", "MatchAny"),
    "MoreLikeThis": ("paradedb.search", "MoreLikeThis"),
    "ParadeDB": ("paradedb.search", "ParadeDB"),
    "Parse": ("paradedb.search", "Parse"),
    "Phrase": ("paradedb.search", "Phrase"),
    "PhrasePrefix": ("paradedb.search", "PhrasePrefix"),
    "Proximity": ("paradedb.search", "Proximity"),
    "ProxRegex": ("paradedb.search", "ProxRegex"),
    "ProxNot": ("paradedb.search", "ProxNot"),
    "RangeRelation": ("paradedb.search", "RangeRelation"),
    "RangeTerm": ("paradedb.search", "RangeTerm"),
    "RangeType": ("paradedb.search", "RangeType"),
    "Regex": ("paradedb.search", "Regex"),
    "RegexPhrase": ("paradedb.search", "RegexPhrase"),
    "Slop": ("paradedb.search", "Slop"),
    "Term": ("paradedb.search", "Term"),
    "TermSet": ("paradedb.search", "TermSet"),
    "Tokenized": ("paradedb.search", "Tokenized"),
    "Tokenizer": ("paradedb.search", "Tokenizer"),
}


def __getattr__(name: str) -> Any:
    export = _EXPORTS.get(name)
    if export is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = export
    value = getattr(import_module(module_name), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
