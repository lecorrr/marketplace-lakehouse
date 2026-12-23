{# The numbers of a day, by the table that has their steps. #}
{% macro numbers_by_table() -%}
    {{ return({
        'orders_by_day': ['orders_placed', 'orders_cancelled'],
        'sales_by_day': ['items_sold', 'turnover', 'turnover_kept', 'commission', 'refunds'],
        'offers_by_day': ['offers', 'offers_on_sale', 'price_total'],
        'parcels_by_day': ['parcels_accepted', 'delivery_cost', 'parcels_delivered'],
        'price_lists_by_day': ['products_listed', 'prices_listed'],
        'clicks_by_day': ['visitors', 'searches', 'product_views', 'added_to_cart', 'purchases'],
    }) }}
{%- endmacro %}

{# What there is at the end of a day, and not what happened on it, adds up over all days before. #}
{% macro adds_up_over_days(table) -%}
    {{ return(table == 'offers_by_day') }}
{%- endmacro %}


{# The last moment at which anything became known. #}
{% macro last_moment() -%}
    select max(known_at) as known_at
    from (
        {% for table in numbers_by_table() -%}
        select max(known_at) as known_at from {{ ref(table) }}
        {%- if not loop.last %} union all {% endif %}
        {% endfor -%}
    ) as moments
{%- endmacro %}


{# All numbers of the days in `asked`, each as it was known at the moment beside it. #}
{% macro numbers_as_known(asked) -%}
    {%- set tables = numbers_by_table() -%}
    select
        {{ asked }}.day, {{ asked }}.known_at
        {%- for table, numbers in tables.items() %}{% for number in numbers %},
        coalesce({{ table }}.{{ number }}, 0) as {{ number }}
        {%- endfor %}{% endfor %}
    from {{ asked }}
    {% for table, numbers in tables.items() -%}
    left join (
        select
            wanted.day, wanted.known_at
            {%- for number in numbers %}, sum(steps.{{ number }}) as {{ number }}{% endfor %}
        from {{ asked }} as wanted
        inner join {{ ref(table) }} as steps
            on steps.known_at <= wanted.known_at
            and steps.day {{ '<=' if adds_up_over_days(table) else '=' }} wanted.day
        group by wanted.day, wanted.known_at
    ) as {{ table }}
        on {{ table }}.day = {{ asked }}.day and {{ table }}.known_at = {{ asked }}.known_at
    {% endfor %}
{%- endmacro %}
