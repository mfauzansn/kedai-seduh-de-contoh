{# Skema persis seperti yang ditulis di dbt_project.yml (staging, marts), bukan "main_staging". #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}
