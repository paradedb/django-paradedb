"""Tests for ParadeDB queries using the Django query builder.

By default, every test in this file should assert against the full
generated SQL string and run the query against the DB to make sure
the SQL is valid. We usually don't care about the results returned
from the DB as long as the SQL itself is valid.
"""

from typing import ClassVar

import pytest
from django.contrib.postgres.fields import ArrayField
from django.db import connection
from django.db.models import (
    BooleanField,
    Count,
    ExpressionWrapper,
    F,
    Func,
    OuterRef,
    Q,
    Subquery,
    TextField,
    Value,
    Window,
)
from django.db.models import (
    Exists as DjangoExists,
)
from django.db.models.functions import Cast, Coalesce, Trim
from django.test.utils import CaptureQueriesContext

from paradedb.functions import (
    Agg,
    CombineAgg,
    Score,
    ScoreExplanation,
    Snippet,
    SnippetPositions,
    Snippets,
)
from paradedb.search import (
    All,
    Boost,
    Const,
    Exists,
    Fuzzy,
    FuzzyTerm,
    MatchAll,
    MatchAny,
    MoreLikeThis,
    ParadeDB,
    Parse,
    Phrase,
    PhrasePrefix,
    Proximity,
    ProxNot,
    ProxRegex,
    RangeTerm,
    Regex,
    RegexPhrase,
    Slop,
    Term,
    TermSet,
    Tokenized,
    Tokenizer,
)
from paradedb.vector import CosineDistance, InnerProduct, L2Distance, parse_vector
from tests.models import MockItem

pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db(transaction=True),
    pytest.mark.usefixtures("mock_items"),
]


def _run_query(queryset) -> None:
    sql, params = queryset.query.sql_with_params()
    with connection.cursor() as cursor:
        cursor.execute(sql, params)


class TestAggAnnotation:
    """Test Agg annotation SQL generation."""

    pytestmark = pytest.mark.usefixtures("mock_items")

    def test_combine_agg_across_groups(self) -> None:
        queryset = (
            MockItem.objects.filter(id=ParadeDB(All()))
            .values(stock=F("in_stock"))
            .annotate(
                group_rows=Count("id"),
                total=Window(CombineAgg(Agg('{"value_count": {"field": "id"}}'))),
            )
            .order_by("stock")
        )
        assert str(queryset.query) == (
            'SELECT "mock_items"."in_stock" AS "stock", '
            'COUNT("mock_items"."id") AS "group_rows", '
            'pdb.combine_agg(pdb.agg(\'{"value_count": {"field": "id"}}\')) OVER () AS "total" '
            'FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.all() '
            "GROUP BY 1 ORDER BY 1 ASC"
        )
        rows = list(queryset)
        assert len(rows) == 2
        total = sum(row["group_rows"] for row in rows)
        assert all(row["total"]["value"] == total for row in rows)

    def test_combine_agg_rejects_filtered_inner_aggregate(self) -> None:
        with pytest.raises(ValueError, match="filtered"):
            CombineAgg(Agg('{"value_count": {"field": "id"}}', filter=Q(in_stock=True)))

    def test_agg_annotation_with_raw_sql(self) -> None:
        json_spec = '{"value_count": {"field": "id"}}'
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(facets=Window(expression=Agg(json_spec)))[:10]
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"value_count": {"field": "id"}}\') OVER () AS "facets" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\' LIMIT 10'
        )
        _run_query(queryset)

    def test_agg_single_value_count(self) -> None:
        queryset = MockItem.objects.filter(
            category=ParadeDB(Term("electronics"))
        ).annotate(agg=Window(expression=Agg('{"value_count": {"field": "id"}}')))[:1]
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"value_count": {"field": "id"}}\') OVER () AS "agg" FROM "mock_items" WHERE "mock_items"."category" @@@ pdb.term(\'electronics\') LIMIT 1'
        )
        _run_query(queryset)

    def test_agg_grouped_by_rating(self) -> None:
        queryset = (
            MockItem.objects.filter(category=ParadeDB(Term("electronics")))
            .values(rating_value=F("rating"))
            .annotate(agg=Agg('{"value_count": {"field": "id"}}'))
            .order_by("rating_value")[:5]
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."rating" AS "rating_value", pdb.agg(\'{"value_count": {"field": "id"}}\') AS "agg" FROM "mock_items" WHERE "mock_items"."category" @@@ pdb.term(\'electronics\') GROUP BY 1 ORDER BY 1 ASC LIMIT 5'
        )
        _run_query(queryset)

    def test_agg_multiple_aggregations(self) -> None:
        queryset = MockItem.objects.filter(
            category=ParadeDB(Term("electronics"))
        ).annotate(
            avg_rating=Window(expression=Agg('{"avg": {"field": "rating"}}')),
            count=Window(expression=Agg('{"value_count": {"field": "id"}}')),
        )[:1]
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"avg": {"field": "rating"}}\') OVER () AS "avg_rating", pdb.agg(\'{"value_count": {"field": "id"}}\') OVER () AS "count" FROM "mock_items" WHERE "mock_items"."category" @@@ pdb.term(\'electronics\') LIMIT 1'
        )
        _run_query(queryset)

    def test_agg_with_all_query(self) -> None:
        queryset = MockItem.objects.filter(id=ParadeDB(All())).annotate(
            agg=Window(expression=Agg('{"value_count": {"field": "id"}}'))
        )[:1]
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"value_count": {"field": "id"}}\') OVER () AS "agg" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.all() LIMIT 1'
        )
        _run_query(queryset)

    def test_agg_with_filter_runs_query(self) -> None:
        queryset = (
            MockItem.objects.filter(id=ParadeDB(All()))
            .values(rating_value=F("rating"))
            .annotate(
                agg=Agg(
                    '{"value_count": {"field": "id"}}',
                    filter=Q(in_stock=True),
                )
            )
            .order_by("rating_value")[:5]
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."rating" AS "rating_value", pdb.agg(\'{"value_count": {"field": "id"}}\') FILTER (WHERE "mock_items"."in_stock") AS "agg" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.all() GROUP BY 1 ORDER BY 1 ASC LIMIT 5'
        )
        _run_query(queryset)

    def test_agg_terms_on_json_subfield(self) -> None:
        queryset = MockItem.objects.filter(id=ParadeDB(All())).annotate(
            agg=Window(expression=Agg('{"terms": {"field": "metadata.color"}}'))
        )[:1]
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"terms": {"field": "metadata.color"}}\') OVER () AS "agg" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.all() LIMIT 1'
        )
        _run_query(queryset)


class TestFacets:
    """Test facets SQL generation helpers."""

    def test_facets_window_annotation_exact_false(self) -> None:
        json_spec = (
            '{"terms":{"field":"metadata.color","order":{"_count":"desc"},"size":10}}'
        )
        queryset = MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))[
            :10
        ].annotate(facets=Window(expression=Agg(json_spec, exact=False)))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.agg(\'{"terms":{"field":"metadata.color","order":{"_count":"desc"},"size":10}}\', false) OVER () AS "facets" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\' LIMIT 10'
        )
        _run_query(queryset)

    def test_facets_requires_paradedb_search_condition(self) -> None:
        queryset = MockItem.objects.filter(rating=5).order_by("id")[:5]
        with pytest.raises(ValueError, match="ParadeDB search condition"):
            queryset.facets("category")

    def test_facets_requires_order_by_and_limit(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
        with pytest.raises(ValueError, match=r"order_by\(\) and a LIMIT"):
            queryset.facets("category")

    def test_facets_exact_false_requires_window(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
        with pytest.raises(ValueError, match="exact=False"):
            queryset.facets("category", include_rows=False, exact=False)

    def test_facets_multiple_fields_specs(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).order_by("id")[:5]
        specs = queryset._build_agg_specs(
            fields=["category", "rating"],
            size=10,
            order="-count",
            missing=None,
            agg=None,
        )
        assert specs == {
            "category_terms": '{"terms":{"field":"category","order":{"_count":"desc"},"size":10}}',
            "rating_terms": '{"terms":{"field":"rating","order":{"_count":"desc"},"size":10}}',
        }

    def test_facets_single_field_spec_shape(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).order_by("id")[:5]
        specs = queryset._build_agg_specs(
            fields=["category"],
            size=5,
            order="-count",
            missing=None,
            agg=None,
        )
        assert specs == {
            "_paradedb_facets": '{"terms":{"field":"category","order":{"_count":"desc"},"size":5}}'
        }

    def test_facets_missing_allows_non_string(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).order_by("id")[:5]
        specs = queryset._build_agg_specs(
            fields=["in_stock"],
            size=None,
            order=None,
            missing=False,
            agg=None,
        )
        assert specs == {
            "_paradedb_facets": '{"terms":{"field":"in_stock","missing":false}}'
        }

    def test_facets_requires_unique_fields(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).order_by("id")[:5]
        with pytest.raises(ValueError, match="unique"):
            queryset.facets("category", "category")


class TestParadeDBLookup:
    """Test ParadeDB lookup SQL generation."""

    def test_single_term_search(self) -> None:
        """Single term generates: WHERE description &&& 'shoes'."""
        queryset = MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)

    def test_and_search_multiple_terms(self) -> None:
        """Multiple terms generate: WHERE description &&& ARRAY[...]"""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("running", "shoes"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'running\', \'shoes\']'
        )
        _run_query(queryset)

    def test_and_search_three_terms(self) -> None:
        """Edge case: three terms for AND search."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("running", "shoes", "lightweight"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'running\', \'shoes\', \'lightweight\']'
        )
        _run_query(queryset)

    def test_match_all_accepts_database_function_value(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll(Trim(Value("shoes "))))
        )
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& TRIM(%s)'
        )
        assert params == ("shoes ",)
        _run_query(queryset)

    def test_match_all_accepts_cast_database_function_value(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAll(
                    Cast(
                        Func(
                            Value("running,shoes"),
                            Value(","),
                            function="string_to_array",
                        ),
                        ArrayField(TextField()),
                    )
                )
            )
        )
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& (string_to_array(%s, %s))::text[]'
        )
        assert params == ("running,shoes", ",")
        _run_query(queryset)

    def test_match_any_accepts_database_function_value(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny(Trim(Value("shoes "))))
        )
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| TRIM(%s)'
        )
        assert params == ("shoes ",)
        _run_query(queryset)

    def test_term_accepts_database_function_value(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Term(Trim(Value("shoes "))))
        )
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.term(TRIM(%s))'
        )
        assert params == ("shoes ",)
        _run_query(queryset)


class TestSearchTermInSubquery:
    # Django 6.1 quotes its generated subquery table aliases.
    def test_contains_subquery(self) -> None:
        term = ParadeDB(
            Term(
                Cast(
                    Subquery(MockItem.objects.values("category")[:1]),
                    TextField(),
                )
            )
        )
        assert term.contains_subquery

    def test_pk_in_subquery(self) -> None:
        queryset = MockItem.objects.filter(
            pk__in=MockItem.objects.filter(
                description=ParadeDB(MatchAll("shoes"))
            ).values("pk")
        )
        assert (
            # Django 4.2 omits the selected-column alias added by newer versions.
            str(queryset.query).replace('"U0"', "U0").replace(' AS "pk"', "")
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" IN (SELECT U0."id" FROM "mock_items" U0 WHERE U0."description" &&& \'shoes\')'
        )
        _run_query(queryset)

    def test_pk_in_subquery_with_column_expression(self) -> None:
        queryset = MockItem.objects.filter(
            pk__in=MockItem.objects.filter(
                description=ParadeDB(Term(Trim(F("category"))))
            ).values("pk")
        )
        assert (
            # Django 4.2 omits the selected-column alias added by newer versions.
            str(queryset.query).replace('"U0"', "U0").replace(' AS "pk"', "")
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" IN (SELECT U0."id" FROM "mock_items" U0 WHERE U0."description" @@@ pdb.term(TRIM(U0."category")))'
        )
        _run_query(queryset)

    def test_pk_in_subquery_with_f_expression(self) -> None:
        queryset = MockItem.objects.filter(
            pk__in=MockItem.objects.filter(
                description=ParadeDB(Term(F("category")))
            ).values("pk")
        )
        assert (
            # Django 4.2 omits the selected-column alias added by newer versions.
            str(queryset.query).replace('"U0"', "U0").replace(' AS "pk"', "")
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" IN (SELECT U0."id" FROM "mock_items" U0 WHERE U0."description" @@@ pdb.term(U0."category"))'
        )
        _run_query(queryset)

    def test_pk_in_subquery_with_modified_column_expression(self) -> None:
        queryset = MockItem.objects.filter(
            pk__in=MockItem.objects.filter(
                description=ParadeDB(Boost(Term(Trim(F("category"))), 2.0))
            ).values("pk")
        )
        assert (
            # Django 4.2 omits the selected-column alias added by newer versions.
            str(queryset.query).replace('"U0"', "U0").replace(' AS "pk"', "")
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" IN (SELECT U0."id" FROM "mock_items" U0 WHERE U0."description" @@@ pdb.term(TRIM(U0."category"))::pdb.boost(2.0))'
        )
        _run_query(queryset)

    def test_exists_with_outerref(self) -> None:
        queryset = MockItem.objects.filter(
            DjangoExists(
                MockItem.objects.filter(
                    pk=OuterRef("pk"),
                    description=ParadeDB(MatchAll("shoes")),
                )
            )
        )
        assert (
            str(queryset.query).replace('"U0"', "U0")
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE EXISTS(SELECT 1 AS "a" FROM "mock_items" U0 WHERE (U0."description" &&& \'shoes\' AND U0."id" = ("mock_items"."id")) LIMIT 1)'
        )
        _run_query(queryset)

    def test_group_by_expression_containing_term(self) -> None:
        queryset = (
            MockItem.objects.annotate(
                hit=ExpressionWrapper(
                    Q(description=ParadeDB(MatchAll("shoes"))),
                    output_field=BooleanField(),
                )
            )
            .values("hit")
            .annotate(n=Count("id"))
        )
        assert (
            str(queryset.query).replace('"U0"', "U0")
            == 'SELECT "mock_items"."description" &&& \'shoes\' AS "hit", COUNT("mock_items"."id") AS "n" FROM "mock_items" GROUP BY 1'
        )
        _run_query(queryset)

    def test_aggregate_with_filtered_count(self) -> None:
        with CaptureQueriesContext(connection) as queries:
            MockItem.objects.aggregate(
                n=Count("id", filter=Q(description=ParadeDB(MatchAll("shoes"))))
            )
        assert (
            queries[0]["sql"]
            == 'SELECT COUNT("mock_items"."id") FILTER (WHERE "mock_items"."description" &&& \'shoes\') AS "n" FROM "mock_items"'
        )

    def test_aggregate_filter_references_annotation(self) -> None:
        with CaptureQueriesContext(connection) as queries:
            MockItem.objects.annotate(search_term=Trim(F("category"))).aggregate(
                n=Count(
                    "id",
                    filter=Q(
                        description=ParadeDB(Term(Cast(F("search_term"), TextField())))
                    ),
                )
            )
        assert (
            queries[0]["sql"]
            == 'SELECT COUNT("mock_items"."id") FILTER (WHERE "mock_items"."description" @@@ pdb.term((TRIM("mock_items"."category"))::text)) AS "n" FROM "mock_items"'
        )

    def test_sliced_aggregate_with_column_expression(self) -> None:
        with CaptureQueriesContext(connection) as queries:
            MockItem.objects.order_by("pk")[:5].aggregate(
                n=Count(
                    "id",
                    filter=Q(description=ParadeDB(Term(Trim(F("category"))))),
                )
            )
        assert (
            queries[0]["sql"]
            == 'SELECT COUNT("__col1") FILTER (WHERE "__col2" @@@ pdb.term(TRIM("__col3"))) FROM (SELECT "mock_items"."id" AS "__col1", "mock_items"."description" AS "__col2", "mock_items"."category" AS "__col3" FROM "mock_items" ORDER BY "mock_items"."id" ASC LIMIT 5) subquery'
        )


class TestMoreLikeThis:
    """Test MoreLikeThis SQL generation."""

    def test_mlt_by_id(self) -> None:
        queryset = MockItem.objects.filter(id=ParadeDB(MoreLikeThis(id=5)))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.more_like_this(5)'
        )
        _run_query(queryset)

    def test_mlt_with_integer_id_and_options(self) -> None:
        queryset = MockItem.objects.filter(
            id=ParadeDB(
                MoreLikeThis(
                    id=5,
                    fields=["description"],
                    min_term_freq=2,
                    max_query_terms=10,
                    min_doc_freq=1,
                    min_word_length=3,
                    max_word_length=20,
                    stopwords=["the", "and", "or"],
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.more_like_this(5, ARRAY[description]::text[], min_term_frequency => 2, max_query_terms => 10, min_doc_frequency => 1, min_word_length => 3, max_word_length => 20, stopwords => ARRAY[the, and, or])'
        )

    def test_mlt_string_id_with_options(self) -> None:
        queryset = MockItem.objects.filter(
            id=ParadeDB(
                MoreLikeThis(
                    id="foo",
                    fields=["description"],
                    min_term_freq=2,
                    max_query_terms=10,
                    min_doc_freq=1,
                    min_word_length=3,
                    max_word_length=20,
                    stopwords=["the", "and", "or"],
                )
            )
        )

        sql, params = queryset.query.sql_with_params()

        _assert_sql(
            sql,
            """
            SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
            FROM "mock_items"
            WHERE "mock_items"."id" @@@ pdb.more_like_this(%s, ARRAY[%s]::text[], min_term_frequency => 2, max_query_terms => 10, min_doc_frequency => 1, min_word_length => 3, max_word_length => 20, stopwords => ARRAY[%s, %s, %s])
            """,
        )
        assert params == ("foo", "description", "the", "and", "or")


class TestExactLiteralDisjunction:
    """Test exact literal OR search SQL generation."""

    def test_single_string_or(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny("running shoes"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| \'running shoes\''
        )
        _run_query(queryset)

    def test_multiple_strings_or(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny("shoes", "boots"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| ARRAY[\'shoes\', \'boots\']'
        )
        _run_query(queryset)


class TestPhraseSearch:
    """Test Phrase search SQL generation."""

    def test_phrase_search(self) -> None:
        """Phrase generates: WHERE description ### 'wireless bluetooth'."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(Phrase("wireless bluetooth"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ### \'wireless bluetooth\''
        )
        _run_query(queryset)

    def test_phrase_with_slop(self) -> None:
        """Phrase with slop: WHERE description ### 'running shoes'::pdb.slop(1)."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(Phrase(Slop("running shoes", 1)))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ### \'running shoes\'::pdb.slop(1)'
        )
        _run_query(queryset)

    def test_phrase_with_multiple_terms(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Phrase("running shoes", "sneakers"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ### ARRAY[\'running shoes\', \'sneakers\']'
        )
        _run_query(queryset)

    def test_phrase_with_multiple_terms_and_slop(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Phrase(Slop(("running shoes", "sneakers"), 7)))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ### ARRAY[\'running shoes\', \'sneakers\']::pdb.slop(7)'
        )
        _run_query(queryset)


class TestProximitySearch:
    """Test Proximity search SQL generation."""

    def test_proximity_exclusion(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(ProxNot("shoes", "running", pre_distance=0))
        )
        assert "pdb.prox_not(('shoes'), ('running'), 0, NULL)" in str(queryset.query)
        _run_query(queryset)

    def test_proximity_unordered(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Proximity("running").within(2, "shoes"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## \'shoes\')'
        )
        _run_query(queryset)

    def test_proximity_ordered(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Proximity("running").within(2, "shoes", ordered=True))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ##> 2 ##> \'shoes\')'
        )
        _run_query(queryset)

    def test_proximity_with_boost(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Boost(Proximity("running").within(2, "shoes"), 1.5))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## \'shoes\')::pdb.boost(1.5)'
        )
        _run_query(queryset)

    def test_proximity_with_const(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Const(Proximity("running").within(2, "shoes"), 1.0))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## \'shoes\')::pdb.const(1.0)'
        )
        _run_query(queryset)

    def test_proximity_three_terms_chain(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity("running").within(2, "shoes").within(2, "lightweight")
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## \'shoes\' ## 2 ## \'lightweight\')'
        )
        _run_query(queryset)

    def test_proximity_distance_negative_rejected(self) -> None:
        with pytest.raises(
            ValueError, match=r"Proximity distance must be zero or positive\."
        ):
            Proximity("running").within(-1, "shoes")

    def test_proximity_without_nodes_rejected(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(Proximity("running")))
        with pytest.raises(
            TypeError,
            match=r"Unsupported ParadeDB term type",
        ):
            _ = str(queryset.query)


class TestDistanceOption:
    def test_match_distance_single(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny(Fuzzy("sheos", 1)))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| \'sheos\'::pdb.fuzzy(1)'
        )
        _run_query(queryset)

    def test_match_distance_multiple_terms(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny(Fuzzy(("runnning", "shoez"), 1)))
        )
        # Fuzzy is applied to the whole array, not per-element
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| ARRAY[\'runnning\', \'shoez\']::pdb.fuzzy(1)'
        )
        _run_query(queryset)


class TestTokenizerOverride:
    def test_match_with_tokenizer(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAll(
                    Tokenized("running shoes", Tokenizer.whitespace()),
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& \'running shoes\'::pdb.whitespace'
        )
        _run_query(queryset)

    def test_match_or_with_tokenizer(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAny(Tokenized("running shoes", Tokenizer.whitespace()))
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| \'running shoes\'::pdb.whitespace'
        )
        _run_query(queryset)

    def test_phrase_with_tokenizer(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Phrase(Tokenized("running shoes", Tokenizer.whitespace()))
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ### \'running shoes\'::pdb.whitespace'
        )
        _run_query(queryset)

    def test_match_with_tokenizer_args(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAll(
                    Tokenized(
                        "running shoes",
                        Tokenizer.whitespace(options={"lowercase": False}),
                    ),
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& \'running shoes\'::pdb.whitespace(\'lowercase=false\')'
        )
        _run_query(queryset)

    def test_match_with_tokenizer_multi_args(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAny(
                    Tokenized(
                        "wireless keyboard",
                        Tokenizer.simple(
                            options={"lowercase": False, "remove_long": 20}
                        ),
                    ),
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" ||| \'wireless keyboard\'::pdb.simple(\'lowercase=false\',\'remove_long=20\')'
        )
        _run_query(queryset)

    def test_match_with_tokenizer_positional_args(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAll(Tokenized("running shoes", Tokenizer.ngram(3, 3)))
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& \'running shoes\'::pdb.ngram(3,3)'
        )
        _run_query(queryset)

    def test_tokenizer_with_boost(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                MatchAll(
                    Boost(Tokenized("shoes", Tokenizer.whitespace()), 2.0),
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\'::pdb.whitespace::pdb.boost(2.0)'
        )
        _run_query(queryset)


class TestParseQuery:
    """Test Parse query SQL generation."""

    def test_parse_query(self) -> None:
        """Parse generates: WHERE description @@@ pdb.parse(..., lenient => true)."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(Parse("running AND shoes", lenient=True))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.parse(\'running AND shoes\', lenient => true)'
        )
        _run_query(queryset)

    def test_parse_query_with_conjunction_mode(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Parse("running shoes", conjunction_mode=True))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.parse(\'running shoes\', conjunction_mode => true)'
        )
        _run_query(queryset)


class TestPhrasePrefixQuery:
    """Test phrase_prefix query SQL generation."""

    def test_phrase_prefix_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(PhrasePrefix("running", "sh"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.phrase_prefix(ARRAY[\'running\', \'sh\'])'
        )
        _run_query(queryset)

    def test_phrase_prefix_with_max_expansion(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(PhrasePrefix("running", "sh", max_expansion=50))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.phrase_prefix(ARRAY[\'running\', \'sh\'], max_expansion => 50)'
        )
        _run_query(queryset)

    def test_phrase_prefix_with_boost(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Boost(PhrasePrefix("running", "sh"), 2.0))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.phrase_prefix(ARRAY[\'running\', \'sh\'])::pdb.boost(2.0)'
        )
        _run_query(queryset)

    def test_phrase_prefix_with_const(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Const(PhrasePrefix("running", "sh"), 1.0))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.phrase_prefix(ARRAY[\'running\', \'sh\'])::pdb.const(1.0)'
        )
        _run_query(queryset)

    def test_phrase_prefix_requires_terms(self) -> None:
        with pytest.raises(
            ValueError, match=r"PhrasePrefix requires at least one phrase term\."
        ):
            PhrasePrefix()


class TestRegexPhraseQuery:
    def test_regex_phrase_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(RegexPhrase("run.*", "sho.*"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.regex_phrase(ARRAY[\'run.*\', \'sho.*\'])'
        )
        _run_query(queryset)

    def test_regex_phrase_with_options(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                RegexPhrase("run.*", "sho.*", slop=2, max_expansions=100)
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.regex_phrase(ARRAY[\'run.*\', \'sho.*\'], slop => 2, max_expansions => 100)'
        )
        _run_query(queryset)


class TestProximityAdvancedQuery:
    def test_proximity_regex_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Proximity("running").within(1, ProxRegex("sho.*")))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 1 ## pdb.prox_regex(\'sho.*\'))'
        )
        _run_query(queryset)

    def test_proximity_array_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Proximity(["sleek", "running"]).within(1, "shoes"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (pdb.prox_array(\'sleek\', \'running\') ## 1 ## \'shoes\')'
        )
        _run_query(queryset)

    def test_proximity_array_with_prox_regex_items(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity(["chicken", ProxRegex("r..s")]).within(1, "delicious")
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (pdb.prox_array(\'chicken\', pdb.prox_regex(\'r..s\')) ## 1 ## \'delicious\')'
        )
        _run_query(queryset)

    def test_proximity_array_with_prox_regex_custom_expansions(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity([ProxRegex("sl.*", max_expansions=100), "white"]).within(
                    1,
                    "shoes",
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (pdb.prox_array(pdb.prox_regex(\'sl.*\', 100), \'white\') ## 1 ## \'shoes\')'
        )
        _run_query(queryset)

    def test_proximity_array_regex_rhs_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity("running").within(
                    1,
                    ProxRegex("sho.*", max_expansions=80),
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 1 ## pdb.prox_regex(\'sho.*\', 80))'
        )
        _run_query(queryset)

    def test_proximity_array_list_rhs_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity("running").within(
                    1,
                    ["shoes", ProxRegex("boot.*", max_expansions=80)],
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 1 ## pdb.prox_array(\'shoes\', pdb.prox_regex(\'boot.*\', 80)))'
        )
        _run_query(queryset)

    def test_proximity_chain_mixed_ordering_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity(ProxRegex("sho.*"))
                .within(1, ["history", "science"], ordered=True)
                .within(5, "hardcover")
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (pdb.prox_regex(\'sho.*\') ##> 1 ##> pdb.prox_array(\'history\', \'science\') ## 5 ## \'hardcover\')'
        )
        _run_query(queryset)

    def test_proximity_nested_child_constructor_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity("running")
                .within(
                    2,
                    [ProxRegex("sho.*", max_expansions=80), "boots"],
                )
                .within(4, "hardcover", ordered=True)
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## pdb.prox_array(pdb.prox_regex(\'sho.*\', 80), \'boots\') ##> 4 ##> \'hardcover\')'
        )
        _run_query(queryset)

    def test_proximity_associativity_parenthesizes_grouped_rhs(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Proximity("running").within(
                    2, Proximity("shoes").within(4, "hardcover", ordered=True)
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## (\'shoes\' ##> 4 ##> \'hardcover\'))'
        )
        _run_query(queryset)

    def test_deeply_nested_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                Boost(
                    Proximity("running")
                    .within(
                        2,
                        Proximity(
                            [
                                "shoes",
                                ProxRegex("sho.*"),
                                ["shoe", [ProxRegex("shoe")]],
                            ]
                        )
                        .within(4, "hardcover", ordered=True)
                        .within(100, "foo"),
                    )
                    .within(2, ProxRegex("bar")),
                    1.2,
                )
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ (\'running\' ## 2 ## (pdb.prox_array(\'shoes\', pdb.prox_regex(\'sho.*\'), pdb.prox_array(\'shoe\', pdb.prox_array(pdb.prox_regex(\'shoe\')))) ##> 4 ##> \'hardcover\' ## 100 ## \'foo\') ## 2 ## pdb.prox_regex(\'bar\'))::pdb.boost(1.2)'
        )
        _run_query(queryset)


class TestRangeTermQuery:
    def test_range_term_scalar_query(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(RangeTerm(10)))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.range_term(10)'
        )
        _run_query(queryset)

    def test_range_term_relation_query(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(
                RangeTerm("(10, 12]", relation="Intersects", range_type="int4range")
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.range_term(\'(10, 12]\'::int4range, \'Intersects\')'
        )
        _run_query(queryset)

    def test_range_term_relation_requires_range_type(self) -> None:
        with pytest.raises(ValueError, match=r"RangeTerm relation requires range_type"):
            RangeTerm("(10, 12]", relation="Intersects")

    def test_range_term_range_type_requires_relation(self) -> None:
        with pytest.raises(
            ValueError, match=r"RangeTerm range_type is only valid when relation"
        ):
            RangeTerm("(10, 12]", range_type="int4range")

    def test_range_term_invalid_range_type(self) -> None:
        with pytest.raises(ValueError, match=r"Range type must be one of"):
            RangeTerm("(10, 12]", relation="Intersects", range_type="badtype")


class TestTermQuery:
    """Test Term query SQL generation."""

    def test_term_query(self) -> None:
        """Term generates: WHERE description @@@ pdb.term('shoes')."""
        queryset = MockItem.objects.filter(description=ParadeDB(Term("shoes")))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.term(\'shoes\')'
        )
        _run_query(queryset)


class TestRegexQuery:
    """Test Regex query SQL generation."""

    def test_regex_query(self) -> None:
        """Regex generates: WHERE description @@@ pdb.regex('run.*shoes')."""
        queryset = MockItem.objects.filter(description=ParadeDB(Regex("run.*shoes")))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.regex(\'run.*shoes\')'
        )
        _run_query(queryset)


class TestExistsQuery:
    def test_exists_basic(self) -> None:
        queryset = MockItem.objects.filter(id=ParadeDB(Exists()))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.exists()'
        )
        _run_query(queryset)


class TestFuzzyTermQuery:
    """Test FuzzyTerm query SQL generation."""

    def test_fuzzy_term_with_value(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(FuzzyTerm("shoes")))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.fuzzy_term(\'shoes\')'
        )
        _run_query(queryset)

    def test_fuzzy_term_with_distance(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(Fuzzy(FuzzyTerm("shoes"), 2))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.fuzzy_term(\'shoes\')::pdb.fuzzy(2)'
        )
        _run_query(queryset)


class TestTermSetQuery:
    """Test TermSet query SQL generation."""

    def test_term_set_strings(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(TermSet("shoes", "boots"))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."description" @@@ pdb.term_set(ARRAY[\'shoes\', \'boots\']::text[])'
        )
        _run_query(queryset)

    def test_term_set_integers(self) -> None:
        queryset = MockItem.objects.filter(rating=ParadeDB(TermSet(1, 2, 3)))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."rating" @@@ pdb.term_set(ARRAY[1, 2, 3]::bigint[])'
        )
        _run_query(queryset)

    def test_term_set_booleans(self) -> None:
        queryset = MockItem.objects.filter(in_stock=ParadeDB(TermSet(True, False)))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."in_stock" @@@ pdb.term_set(ARRAY[true, false]::boolean[])'
        )
        _run_query(queryset)


class TestScoreAnnotation:
    """Test Score annotation SQL generation."""

    def test_score_annotation(self) -> None:
        """Score generates: SELECT ..., pdb.score(id) AS search_score."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("running", "shoes"))
        ).annotate(search_score=Score())
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'running\', \'shoes\']'
        )
        _run_query(queryset)

    def test_score_explanation_annotation(self) -> None:
        """ScoreExplanation generates: SELECT ..., pdb.explain_score(id)."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(search_score=Score(), explanation=ScoreExplanation())
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score", pdb.explain_score("mock_items"."id") AS "explanation" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        item = queryset.order_by("-search_score", "id")[0]
        assert item.explanation["value"] == item.search_score

    def test_score_with_ordering(self) -> None:
        """Score with ORDER BY search_score DESC."""
        queryset = (
            MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
            .annotate(search_score=Score())
            .order_by("-search_score")
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\' ORDER BY 9 DESC'
        )
        _run_query(queryset)

    def test_score_filter(self) -> None:
        """Filter by score: WHERE pdb.score(id) > 0."""
        queryset = (
            MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
            .annotate(search_score=Score())
            .filter(search_score__gt=0)
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score" FROM "mock_items" WHERE ("mock_items"."description" &&& \'shoes\' AND pdb.score("mock_items"."id") > 0.0)'
        )
        _run_query(queryset)

    @pytest.mark.usefixtures("mock_items")
    def test_score_filter_range(self) -> None:
        queryset = (
            MockItem.objects.filter(description=ParadeDB(MatchAll("shoes")))
            .annotate(search_score=Score())
            .filter(search_score__gte=0.1, search_score__lte=100)
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score" FROM "mock_items" WHERE ("mock_items"."description" &&& \'shoes\' AND pdb.score("mock_items"."id") >= 0.1 AND pdb.score("mock_items"."id") <= 100.0)'
        )
        _run_query(queryset)

    @pytest.mark.usefixtures("mock_items")
    def test_score_with_coalesce(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(
            search_score=Score(),
            safe_score=Coalesce(Score(), 0.0),
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.score("mock_items"."id") AS "search_score", COALESCE(pdb.score("mock_items"."id"), 0.0) AS "safe_score" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)


class TestComplexQComposition:
    """Test complex Q object boolean composition SQL generation."""

    pytestmark = pytest.mark.usefixtures("mock_items")

    def test_triple_or_paradedb(self) -> None:
        queryset = MockItem.objects.filter(
            Q(description=ParadeDB(MatchAll("shoes")))
            | Q(description=ParadeDB(MatchAll("keyboard")))
            | Q(description=ParadeDB(MatchAll("earbuds")))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE ("mock_items"."description" &&& \'shoes\' OR "mock_items"."description" &&& \'keyboard\' OR "mock_items"."description" &&& \'earbuds\')'
        )
        _run_query(queryset)

    def test_deeply_nested_q(self) -> None:
        queryset = MockItem.objects.filter(
            (
                (
                    Q(description=ParadeDB(MatchAll("shoes")))
                    | Q(description=ParadeDB(MatchAll("boots")))
                )
                & Q(rating__gte=3)
            )
            | Q(category="Electronics")
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE ((("mock_items"."description" &&& \'shoes\' OR "mock_items"."description" &&& \'boots\') AND "mock_items"."rating" >= 3) OR "mock_items"."category" = Electronics)'
        )
        _run_query(queryset)

    def test_q_not_with_or(self) -> None:
        queryset = MockItem.objects.filter(
            (
                Q(description=ParadeDB(MatchAll("shoes")))
                | Q(description=ParadeDB(MatchAll("boots")))
            )
            & ~Q(description=ParadeDB(MatchAll("running")))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE (("mock_items"."description" &&& \'shoes\' OR "mock_items"."description" &&& \'boots\') AND NOT ("mock_items"."description" &&& \'running\'))'
        )
        _run_query(queryset)


class TestMultipleSearchTypes:
    """Test combining different ParadeDB search types SQL generation."""

    pytestmark = pytest.mark.usefixtures("mock_items")

    def test_phrase_with_term_in_q(self) -> None:
        queryset = MockItem.objects.filter(
            Q(description=ParadeDB(Phrase("running shoes")))
            | Q(description=ParadeDB(Term("keyboard")))
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE ("mock_items"."description" ### \'running shoes\' OR "mock_items"."description" @@@ pdb.term(\'keyboard\'))'
        )
        _run_query(queryset)

    def test_chained_filters_all_paradedb(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).filter(description=ParadeDB(MatchAll("running")))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE ("mock_items"."description" &&& \'shoes\' AND "mock_items"."description" &&& \'running\')'
        )
        _run_query(queryset)


class TestSnippetAnnotation:
    """Test Snippet annotation SQL generation."""

    def test_snippet_annotation(self) -> None:
        """Snippet generates: pdb.snippet(description) AS snippet."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny("wireless", "bluetooth"))
        ).annotate(snippet=Snippet("description"))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippet("mock_items"."description") AS "snippet" FROM "mock_items" WHERE "mock_items"."description" ||| ARRAY[\'wireless\', \'bluetooth\']'
        )
        _run_query(queryset)

    def test_snippet_with_custom_formatting(self) -> None:
        """Custom snippet: pdb.snippet(description, '<mark>', '</mark>', 100)."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(
            snippet=Snippet(
                "description",
                start_sel="<mark>",
                stop_sel="</mark>",
                max_num_chars=100,
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippet("mock_items"."description", \'<mark>\', \'</mark>\', 100) AS "snippet" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)


class TestSnippetsAnnotation:
    """Test Snippets annotation SQL generation."""

    def test_snippets_basic(self) -> None:
        """Snippets generates: pdb.snippets(description) AS snippets."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("artistic", "vase"))
        ).annotate(snippets=Snippets("description"))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippets("mock_items"."description") AS "snippets" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'artistic\', \'vase\']'
        )
        _run_query(queryset)

    def test_snippets_with_max_num_chars(self) -> None:
        """Snippets with max_num_chars only."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("artistic", "vase"))
        ).annotate(snippets=Snippets("description", max_num_chars=15))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippets("mock_items"."description", max_num_chars => 15) AS "snippets" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'artistic\', \'vase\']'
        )
        _run_query(queryset)

    def test_snippets_with_limit_and_offset(self) -> None:
        """Snippets with limit and offset uses double-quoted SQL reserved words."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("running"))
        ).annotate(
            snippets=Snippets("description", max_num_chars=15, limit=1, offset=1)
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippets("mock_items"."description", max_num_chars => 15, "limit" => 1, "offset" => 1) AS "snippets" FROM "mock_items" WHERE "mock_items"."description" &&& \'running\''
        )
        _run_query(queryset)

    def test_snippets_with_sort_by(self) -> None:
        """Snippets with sort_by parameter."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("artistic", "vase"))
        ).annotate(
            snippets=Snippets("description", max_num_chars=15, sort_by="position")
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippets("mock_items"."description", max_num_chars => 15, sort_by => \'position\') AS "snippets" FROM "mock_items" WHERE "mock_items"."description" &&& ARRAY[\'artistic\', \'vase\']'
        )
        _run_query(queryset)

    def test_snippets_with_all_params(self) -> None:
        """Snippets with all named parameters."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(
            snippets=Snippets(
                "description",
                start_tag="<mark>",
                end_tag="</mark>",
                max_num_chars=30,
                limit=2,
                offset=0,
                sort_by="score",
            )
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippets("mock_items"."description", start_tag => \'<mark>\', end_tag => \'</mark>\', max_num_chars => 30, "limit" => 2, "offset" => 0, sort_by => \'score\') AS "snippets" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("mock_items")
class TestVectorSearch:
    """Test vector distance SQL generation and Top-K execution on mock_items.

    The shared mock_items_search_idx indexes ``embedding`` with
    ``pdb.vector_cosine_ops``, so cosine queries exercise Top-K index pushdown
    while other operators fall back to a plain sort over the same index.
    """

    query_vector: ClassVar[list[float]] = [1, 0, 0, 0, 0, 0, 0, 0]

    @staticmethod
    def _anchor_embedding() -> list[float]:
        anchor = MockItem.objects.order_by("id").first()
        assert anchor is not None
        assert anchor.embedding is not None
        return list(anchor.embedding)

    def test_l2_distance_order_by(self) -> None:
        queryset = MockItem.objects.order_by(
            L2Distance("embedding", self.query_vector)
        )[:5]
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" ORDER BY ("mock_items"."embedding" <-> %s::pdb.vector) ASC LIMIT 5'
        )
        assert params == ("[1.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]",)
        _run_query(queryset)

    def test_cosine_distance_order_by(self) -> None:
        queryset = MockItem.objects.order_by(
            CosineDistance("embedding", self.query_vector)
        )[:5]
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" ORDER BY ("mock_items"."embedding" <=> %s::pdb.vector) ASC LIMIT 5'
        )
        assert params == ("[1.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]",)
        _run_query(queryset)

    def test_inner_product_order_by(self) -> None:
        queryset = MockItem.objects.order_by(
            InnerProduct("embedding", self.query_vector)
        )[:5]
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" ORDER BY ("mock_items"."embedding" <#> %s::pdb.vector) ASC LIMIT 5'
        )
        assert params == ("[1.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]",)
        _run_query(queryset)

    def test_distance_annotation(self) -> None:
        queryset = MockItem.objects.annotate(
            distance=L2Distance(F("embedding"), [0.5] * 8)
        ).order_by("distance")[:3]
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", ("mock_items"."embedding" <-> %s::pdb.vector) AS "distance" FROM "mock_items" ORDER BY 9 ASC LIMIT 3'
        )
        assert params == ("[0.5,0.5,0.5,0.5,0.5,0.5,0.5,0.5]",)
        _run_query(queryset)

    def test_topk_query_with_match_all_predicate(self) -> None:
        queryset = MockItem.objects.filter(id=ParadeDB(All())).order_by(
            CosineDistance("embedding", self.query_vector)
        )[:2]
        sql, params = queryset.query.sql_with_params()
        assert (
            sql
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding" FROM "mock_items" WHERE "mock_items"."id" @@@ pdb.all() ORDER BY ("mock_items"."embedding" <=> %s::pdb.vector) ASC LIMIT 2'
        )
        assert params == ("[1.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]",)
        _run_query(queryset)

    def test_embedding_roundtrip(self) -> None:
        anchor = MockItem.objects.order_by("id").first()
        assert anchor is not None
        assert isinstance(anchor.embedding, list)
        assert len(anchor.embedding) == 8
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT embedding::text FROM mock_items WHERE id = %s", [anchor.id]
            )
            (raw,) = cursor.fetchone()
        assert anchor.embedding == pytest.approx(parse_vector(raw))

    def test_topk_cosine_query_returns_nearest_neighbors(self) -> None:
        embedding = self._anchor_embedding()
        topk = list(
            MockItem.objects.filter(id=ParadeDB(All()))
            .annotate(distance=CosineDistance("embedding", embedding))
            .order_by("distance")
            .values_list("distance", flat=True)[:3]
        )
        full = sorted(
            MockItem.objects.annotate(
                distance=CosineDistance("embedding", embedding)
            ).values_list("distance", flat=True)
        )
        assert topk == pytest.approx(full[:3])
        assert topk[0] == pytest.approx(0.0, abs=1e-6)

    def test_mismatched_operator_falls_back_to_sort(self) -> None:
        embedding = self._anchor_embedding()
        topk = list(
            MockItem.objects.filter(id=ParadeDB(All()))
            .annotate(distance=L2Distance("embedding", embedding))
            .order_by("distance")
            .values_list("distance", flat=True)[:3]
        )
        full = sorted(
            MockItem.objects.annotate(
                distance=L2Distance("embedding", embedding)
            ).values_list("distance", flat=True)
        )
        assert topk == pytest.approx(full[:3])
        assert topk[0] == pytest.approx(0.0, abs=1e-6)


class TestSnippetPositionsAnnotation:
    """Test SnippetPositions annotation SQL generation."""

    def test_snippet_positions_basic(self) -> None:
        """SnippetPositions generates: pdb.snippet_positions(description)."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(positions=SnippetPositions("description"))
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippet_positions("mock_items"."description") AS "positions" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)

    def test_snippet_positions_with_snippet(self) -> None:
        """SnippetPositions alongside Snippet."""
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAll("shoes"))
        ).annotate(
            snippet=Snippet("description"),
            positions=SnippetPositions("description"),
        )
        assert (
            str(queryset.query)
            == 'SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippet("mock_items"."description") AS "snippet", pdb.snippet_positions("mock_items"."description") AS "positions" FROM "mock_items" WHERE "mock_items"."description" &&& \'shoes\''
        )
        _run_query(queryset)


pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db,
    pytest.mark.usefixtures("mock_items"),
]


def _ids(queryset) -> set[int]:
    return set(queryset.values_list("id", flat=True))


def _raw_ids(sql: str) -> set[int]:
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return {int(row[0]) for row in cursor.fetchall()}


def _where_sql(lhs_sql: str, expr: ParadeDB) -> str:
    sql, _ = expr.as_paradedb_sql(None, lhs_sql)  # type: ignore[arg-type]
    return sql


def _assert_sql(sql: str, expected: str) -> None:
    assert " ".join(sql.split()) == " ".join(expected.split())


def test_fuzzy_transposition_cost_one() -> None:
    queryset = MockItem.objects.filter(
        description=ParadeDB(Fuzzy(Term("shose"), 1, False, True))
    )
    _assert_sql(
        str(queryset.query),
        """
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."description" @@@ pdb.term('shose')::pdb.fuzzy(1, f, t)
        """,
    )
    ids = _ids(queryset)
    assert 3 in ids


def test_boost_multi_term_or_query() -> None:
    # Verifies ARRAY['shoes', 'boots']::pdb.boost(2.0) is valid SQL and executes.
    queryset = MockItem.objects.filter(
        description=ParadeDB(MatchAny(Boost(("shoes", "boots"), 2.0)))
    )
    _assert_sql(
        str(queryset.query),
        """
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."description" ||| ARRAY['shoes', 'boots']::pdb.boost(2.0)
        """,
    )
    ids = _ids(queryset)
    assert ids == {3, 4, 5, 13}


def test_paradedb_operators_over_expression_lhs() -> None:
    expr_where = _where_sql(
        "(description || ' ' || category)",
        ParadeDB(MatchAll(Tokenized("running shoes", Tokenizer.simple()))),
    )
    ids = _raw_ids(f"SELECT id FROM mock_items WHERE {expr_where} ORDER BY id;")
    assert ids


def test_more_like_this_document_input_generates_correct_sql() -> None:
    """MLT with document should generate pdb.more_like_this(%s) with JSON param."""
    query = MockItem.objects.filter(
        id=ParadeDB(MoreLikeThis(document={"description": "wireless earbuds"}))
    )

    sql, params = query.query.sql_with_params()

    _assert_sql(
        sql,
        """
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."id" @@@ pdb.more_like_this(%s)
        """,
    )

    assert len(params) > 0, "Expected at least one parameter"
    json_params = [p for p in params if isinstance(p, str) and "description" in p]
    assert len(json_params) > 0, f"Expected JSON parameter in {params}"
    assert '"wireless earbuds"' in json_params[0], (
        f"Expected JSON content in {json_params[0]}"
    )
    assert "ARRAY[" not in sql or "description" not in sql, (
        f"Should not use array form for document input\nGot SQL: {sql}"
    )


def test_more_like_this_document_as_json_string() -> None:
    """MLT with document as pre-serialized JSON string works correctly."""
    import json

    # Pre-serialize the JSON
    json_doc = json.dumps({"description": "wireless earbuds"})

    query = MockItem.objects.filter(id=ParadeDB(MoreLikeThis(document=json_doc)))

    sql, params = query.query.sql_with_params()

    _assert_sql(
        sql,
        """
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."id" @@@ pdb.more_like_this(%s)
        """,
    )

    # Verify the JSON string is in params
    json_params = [p for p in params if isinstance(p, str) and "wireless" in p]
    assert len(json_params) > 0, f"Expected JSON in params: {params}"

    # Verify it executes and finds similar items
    ids = _ids(query)
    assert 12 in ids  # "Innovative wireless earbuds"


def test_multi_term_fuzzy_match_and_prefix() -> None:
    """FUZZY-5: Match with multiple terms, AND operator, distance=1, and prefix."""
    queryset = MockItem.objects.filter(
        description=ParadeDB(MatchAll(Fuzzy(("slee", "rann"), 1, True)))
    )
    _assert_sql(
        str(queryset.query),
        """
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."description" &&& ARRAY['slee', 'rann']::pdb.fuzzy(1, t)
        """,
    )
    ids = _ids(queryset)
    assert 3 in ids


@pytest.mark.parametrize(
    ("expected", "tokenizer"),
    [
        ("pdb.whitespace", Tokenizer.whitespace()),
        (
            "pdb.whitespace('alias=my_column')",
            Tokenizer.whitespace(options={"alias": "my_column"}),
        ),
        ("pdb.unicode_words", Tokenizer.unicode_words()),
        ("pdb.literal", Tokenizer.literal()),
        ("pdb.literal_normalized", Tokenizer.literal_normalized()),
        ("pdb.ngram(3,3)", Tokenizer.ngram(3, 3)),
        (
            "pdb.ngram(3,3,'positions=true')",
            Tokenizer.ngram(3, 3, options={"positions": True}),
        ),
        ("pdb.edge_ngram(2,5)", Tokenizer.edge_ngram(2, 5)),
        ("pdb.simple", Tokenizer.simple()),
        ("pdb.regex_pattern('.*')", Tokenizer.regex_pattern(".*")),
        ("pdb.chinese_compatible", Tokenizer.chinese_compatible()),
        ("pdb.lindera('chinese')", Tokenizer.lindera("chinese")),
        ("pdb.icu", Tokenizer.icu()),
        ("pdb.jieba", Tokenizer.jieba()),
        ("pdb.source_code", Tokenizer.source_code()),
    ],
)
def test_all_tokenizers(expected: str, tokenizer: Tokenizer) -> None:
    queryset = MockItem.objects.filter(
        description=ParadeDB(MatchAll(Tokenized("running shoes", tokenizer)))
    )

    _ = _ids(queryset)
    _assert_sql(
        str(queryset.query),
        f"""
        SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
        FROM "mock_items"
        WHERE "mock_items"."description" &&& 'running shoes'::{expected}
        """,
    )


@pytest.mark.parametrize("visibility", ["transaction", "raw", "threshold"])
@pytest.mark.django_db
@pytest.mark.integration
@pytest.mark.usefixtures("mock_items")
def test_aggregate_visibility(visibility):
    value = MockItem.objects.aggregate(
        result=Agg('{"value_count":{"field":"id"}}', visibility=visibility)
    )
    assert value["result"]["value"] == MockItem.objects.count()


def test_invalid_aggregate_visibility():
    with pytest.raises(ValueError, match="not both"):
        Agg("{}", visibility="raw", exact=False)


@pytest.mark.integration
@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("mock_items")
def test_snippet_position_pagination():
    query = MockItem.objects.filter(description=ParadeDB(MatchAny("shoes"))).annotate(
        positions=SnippetPositions("description", limit=0, offset=1)
    )
    assert query.exists()
    actual = list(query.values_list("id", "positions").order_by("id"))
    with connection.cursor() as cursor:
        cursor.execute(
            'SELECT id, pdb.snippet_positions(description, "limit" => 0, "offset" => 1) FROM mock_items WHERE description ||| %s ORDER BY id',
            ["shoes"],
        )
        assert actual == cursor.fetchall()


def test_invalid_snippet_position_parameters():
    with pytest.raises(ValueError, match="offset"):
        SnippetPositions("description", offset=-1)


@pytest.mark.integration
@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("mock_items")
class TestPercentInLiterals:
    """Literals containing % reach ParadeDB intact instead of failing in the driver."""

    @pytest.mark.parametrize(
        ("term", "plain_term", "expected"),
        [
            (
                MatchAll("running% shoes"),
                MatchAll("running", "shoes"),
                "&&& 'running% shoes'",
            ),
            (Phrase("running% shoes"), Phrase("running shoes"), "### 'running% shoes'"),
        ],
    )
    def test_percent_is_tokenized_like_other_punctuation(
        self, term: object, plain_term: object, expected: str
    ) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(term))  # type: ignore[arg-type]
        _assert_sql(
            str(queryset.query),
            f"""
            SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
            FROM "mock_items" WHERE "mock_items"."description" {expected}
            """,
        )
        expected_ids = _ids(MockItem.objects.filter(description=ParadeDB(plain_term)))  # type: ignore[arg-type]
        assert expected_ids
        assert _ids(queryset) == expected_ids

    @pytest.mark.parametrize(
        ("term", "expected"),
        [
            (MatchAny("100% cotton"), "||| '100% cotton'"),
            (MatchAny("50%"), "||| '50%'"),
            (MatchAny("50%", "off"), "||| ARRAY['50%', 'off']"),
            (MatchAny("%s"), "||| '%s'"),
            (MatchAny("%(name)s"), "||| '%(name)s'"),
            (
                Parse("shoes 50%", lenient=True),
                "@@@ pdb.parse('shoes 50%', lenient => true)",
            ),
            (Term("100%"), "@@@ pdb.term('100%')"),
            (Regex("sho.*%?"), "@@@ pdb.regex('sho.*%?')"),
            (
                PhrasePrefix("running%", "sh"),
                "@@@ pdb.phrase_prefix(ARRAY['running%', 'sh'])",
            ),
            (FuzzyTerm("shoez%"), "@@@ pdb.fuzzy_term('shoez%')"),
            (
                TermSet("shoes", "50%"),
                "@@@ pdb.term_set(ARRAY['shoes', '50%']::text[])",
            ),
            (
                Proximity("running%").within(2, "shoes"),
                "@@@ ('running%' ## 2 ## 'shoes')",
            ),
        ],
    )
    def test_terms_with_percent_execute(self, term: object, expected: str) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(term))  # type: ignore[arg-type]
        _assert_sql(
            str(queryset.query),
            f"""
            SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
            FROM "mock_items" WHERE "mock_items"."description" {expected}
            """,
        )
        _run_query(queryset)

    def test_placeholder_like_term_keeps_other_parameters_aligned(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny("shoes %s")), category="Footwear"
        )
        sql, params = queryset.query.sql_with_params()
        _assert_sql(
            sql,
            """
            SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding"
            FROM "mock_items" WHERE ("mock_items"."category" = %s AND "mock_items"."description" ||| 'shoes %%s')
            """,
        )
        assert params == ("Footwear",)
        expected = MockItem.objects.filter(
            description=ParadeDB(MatchAny("shoes")), category="Footwear"
        )
        assert set(queryset.values_list("id", flat=True)) == set(
            expected.values_list("id", flat=True)
        )
        assert expected.exists()

    def test_snippet_delimiters_with_percent(self) -> None:
        queryset = MockItem.objects.filter(
            description=ParadeDB(MatchAny("shoes"))
        ).annotate(
            snippet=Snippet(
                "description", start_sel="<b title='100%'>", stop_sel="</b>"
            )
        )
        _assert_sql(
            str(queryset.query),
            """
            SELECT "mock_items"."id", "mock_items"."description", "mock_items"."category", "mock_items"."rating", "mock_items"."in_stock", "mock_items"."created_at", "mock_items"."metadata", "mock_items"."embedding", pdb.snippet("mock_items"."description", '<b title=''100%''>', '</b>') AS "snippet"
            FROM "mock_items" WHERE "mock_items"."description" ||| 'shoes'
            """,
        )
        snippet = queryset.values_list("snippet", flat=True).first()
        assert snippet is not None
        assert "<b title='100%'>" in snippet
        assert "%%" not in snippet

    def test_aggregation_spec_with_percent(self) -> None:
        queryset = MockItem.objects.filter(description=ParadeDB(MatchAny("shoes")))
        with CaptureQueriesContext(connection) as queries:
            facets = queryset.facets(
                agg={
                    "terms": {"field": "rating"},
                    "aggs": {"share%": {"value_count": {"field": "id"}}},
                },
                include_rows=False,
            )
        assert len(queries) == 1
        _assert_sql(
            queries[0]["sql"],
            """
            SELECT pdb.agg('{"aggs":{"share%":{"value_count":{"field":"id"}}},"terms":{"field":"rating"}}') AS "_paradedb_facets"
            FROM "mock_items" WHERE "mock_items"."description" ||| 'shoes'
            """,
        )
        buckets = facets["buckets"]  # type: ignore[index]
        assert buckets
        assert all("share%" in bucket for bucket in buckets)
