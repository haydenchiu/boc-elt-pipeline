{% macro moving_average(column, window_size) %}
    avg({{ column }}) over (
        partition by currency_code
        order by observation_date
        rows between {{ window_size - 1 }} preceding and current row
    )
{% endmacro %}
