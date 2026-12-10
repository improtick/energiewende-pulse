# dbt: Gold layer

Staging views on the Silver tables -> intermediate reshaping -> Kimball marts
(`dim_transmission_zones`, `fct_grid_balance_15min`, `fct_ev_charging_sessions`) and a reporting view.

    make dbt-build                     # seeds, models, tests
    make dbt-build S=staging           # one layer
    make dbt-lint                      # sqlfluff
    make dbt-show Q=q1_green_charging  # business questions in analyses/

Targets: `dev` (gold) · `ci` (gold_ci, used by pull requests) · `prod`.
