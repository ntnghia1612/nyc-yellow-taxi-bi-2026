{% test unique_combination(model, combination_of_columns) %}
    {% set cols_csv = combination_of_columns | join(', ') %}
    SELECT
        {{ cols_csv }},
        COUNT(*) AS dup_count
    FROM {{ model }}
    GROUP BY {{ cols_csv }}
    HAVING COUNT(*) > 1
{% endtest %}
