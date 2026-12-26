{# Bronze keeps upstream text as sent. Trim it and turn blanks into NULL. #}
{% macro clean(column) %}nullif(trim("{{ column }}"), ''){% endmacro %}
