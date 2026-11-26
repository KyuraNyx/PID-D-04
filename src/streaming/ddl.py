"""Streaming migrations sourced from the same SQL file as warehouse bootstrap."""
from pathlib import Path


# The SQL contains plain top-level statements (no procedural bodies with internal semicolons).
STATEMENTS = tuple(statement.strip() for statement in Path(__file__).with_name("schema.sql").read_text().split(";")
                   if statement.strip())
