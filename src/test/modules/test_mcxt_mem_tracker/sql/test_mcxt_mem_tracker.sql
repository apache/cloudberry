create extension test_mcxt_mem_tracker;

select * from check_peak_usage_propagation();

select * from check_alloc_and_free_for_context_types();

select * from check_rebind();

select * from check_mcxt_set_peak_space();

select * from check_no_double_substraction();

select * from check_accuracy_peak_usage_aggregation();
