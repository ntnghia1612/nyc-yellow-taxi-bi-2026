{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- Prevent dbt default concatenation (main_stage, main_dds, main_olap) seen in project_Demo -#}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
