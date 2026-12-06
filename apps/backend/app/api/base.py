"""Базовий клас схем API (T6.1, ТЗ §16): описи полів беруться з docstring під полем.

`use_attribute_docstrings` переносить рядок-docstring після поля в `description` схеми OpenAPI, тож опис лежить
поруч із типом, а TS-типи для UI (T6.4) і довідка (T6.5) отримують його без дублювання. Повноту описів, default і
діапазонів перевіряє `tests/api/test_openapi_complete.py`.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class ApiModel(BaseModel):
    model_config = ConfigDict(use_attribute_docstrings=True)
