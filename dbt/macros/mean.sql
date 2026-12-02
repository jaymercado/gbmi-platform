{#-
    The mean of a float column which does not depend on the order of the rows (week 4 plan 3.5,
    change C68).

    A sum of floats depends on the order of the additions in its last digits, and ClickHouse
    gives the rows of a group no order: two builds of equal rows can differ in the last digits
    of a mean, and so in the content digest of a partition. The values are therefore added as
    decimal numbers with nine places, and a sum of decimal numbers is exact. The mean differs
    from the mean of the floats by less than 0.000000001.

    A value which is no finite number, or which lies outside the range of plus and minus one
    thousand million, counts as no value: ClickHouse cannot turn such a value into a decimal
    number, also not in a row which a condition leaves out, so the value is replaced before the
    conversion. The result is a Nullable(Float64).
-#}
{% macro mean_of(expression) -%}
    {%- set usable -%}
        isFinite({{ expression }}) and abs({{ expression }}) < 1e9
    {%- endset -%}
    avg(if({{ usable }}, toDecimal64(if({{ usable }}, {{ expression }}, 0), 9), null))
{%- endmacro %}
