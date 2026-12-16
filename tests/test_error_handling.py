"""Integration tests for error handling and database diagnostics.

These tests validate that ParadeDB errors are properly propagated through
Django's ORM and that error messages are meaningful to developers.
"""

from __future__ import annotations

import pytest
from django.db import transaction
from django.db.utils import DatabaseError

from paradedb.search import MatchAll, MoreLikeThis, ParadeDB, Parse, Regex
from tests.models import MockItem

pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db(transaction=True),
    pytest.mark.usefixtures("mock_items"),
]


class TestParseQueryErrors:
    """Test error handling for pdb.parse() query syntax errors."""

    def test_invalid_parse_syntax_raises_database_error(self) -> None:
        """Invalid parse syntax raises DatabaseError with helpful message."""
        with pytest.raises(DatabaseError) as exc_info:
            list(
                MockItem.objects.filter(description=ParadeDB(Parse("AND AND invalid")))
            )
        error_msg = str(exc_info.value).lower()
        assert "could not parse query string" in error_msg
        assert "and and invalid" in error_msg

    def test_parse_with_unclosed_quotes(self) -> None:
        """Unclosed quotes in parse query raise clear error."""
        with pytest.raises(DatabaseError) as exc_info:
            list(
                MockItem.objects.filter(description=ParadeDB(Parse('"unclosed quote')))
            )
        error_msg = str(exc_info.value).lower()
        assert "could not parse" in error_msg


class TestRegexQueryErrors:
    """Test error handling for pdb.regex() pattern errors."""

    def test_invalid_regex_pattern_raises_error(self) -> None:
        """Invalid regex pattern raises database error with pattern info."""
        with pytest.raises(DatabaseError) as exc_info:
            list(MockItem.objects.filter(description=ParadeDB(Regex("[invalid(regex"))))
        error_msg = str(exc_info.value).lower()
        assert "regex" in error_msg
        assert "unclosed character class" in error_msg or "invalid" in error_msg

    def test_regex_error_shows_pattern_location(self) -> None:
        """Regex errors show where the pattern is invalid."""
        with pytest.raises(DatabaseError) as exc_info:
            list(MockItem.objects.filter(description=ParadeDB(Regex("(unclosed"))))
        error_msg = str(exc_info.value)
        assert "unclosed" in error_msg.lower()


class TestFieldErrors:
    """Test error handling for field-related issues."""

    def test_more_like_this_nonexistent_id_returns_empty(self) -> None:
        """MoreLikeThis with non-existent ID returns empty result, not error."""
        queryset = MockItem.objects.filter(
            id=ParadeDB(MoreLikeThis(id=999999, fields=["description"]))
        )
        assert queryset.count() == 0


class TestTransactionErrorRecovery:
    """Test error recovery within transactions."""

    def test_error_recovery_with_atomic_block(self) -> None:
        """Errors inside atomic block can be caught and recovered."""
        with pytest.raises(DatabaseError), transaction.atomic():
            list(
                MockItem.objects.filter(description=ParadeDB(Parse("AND AND invalid")))
            )

        assert MockItem.objects.filter(description=ParadeDB(MatchAll("shoes"))).exists()
