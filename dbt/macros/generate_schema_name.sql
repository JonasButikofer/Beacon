{#- Use +schema as-is (gold, silver) instead of dbt's default <target>_<schema>,
    so seeds/marts land in beacon.gold rather than beacon.silver_gold.
    The `sandbox` target (oncall/ agents) puts every model in its own throwaway
    schema next to the cloned bronze tables, so a test build never touches
    silver or gold. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'sandbox' -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim if custom_schema_name else target.schema }}
    {%- endif -%}
{%- endmacro %}
