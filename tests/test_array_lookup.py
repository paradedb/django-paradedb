"""ArrayField supports ParadeDB search and Django array equality."""

import pytest
from django.contrib.postgres.fields import ArrayField
from django.db import connection, models

from paradedb import ParadeDB, Term


class TaggedItem(models.Model):
    tags = ArrayField(models.TextField())

    class Meta:
        managed = False
        db_table = "tagged_items"

    def __str__(self) -> str:
        return ", ".join(self.tags)


@pytest.mark.integration
@pytest.mark.django_db
@pytest.mark.usefixtures("paradedb_ready")
def test_array_field_exact() -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE tagged_items (id integer PRIMARY KEY, tags text[])"
        )
        cursor.execute(
            "INSERT INTO tagged_items VALUES (1, ARRAY['office', 'tech']), (2, ARRAY['office'])"
        )
        cursor.execute(
            "CREATE INDEX tagged_idx ON tagged_items USING paradedb (id, tags)"
        )

    matches = TaggedItem.objects.filter(tags=ParadeDB(Term("office"))).order_by("id")
    assert list(matches.values_list("id", flat=True)) == [1, 2]

    exact = TaggedItem.objects.filter(tags=["office"])
    assert list(exact.values_list("id", flat=True)) == [2]
