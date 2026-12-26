{# dbt would build "staging_marts". Use the configured schema as it is. #}
{% macro generate_schema_name(custom_schema_name, node) %}{{ custom_schema_name or target.schema }}{% endmacro %}
