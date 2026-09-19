-- Ticket/egress binding is now explicit opt-in. Previous releases defaulted
-- egress_mode to state; do not carry that implicit default into the new switch.
UPDATE llm_runtime_config
SET codex_turn_state_json = (
    (codex_turn_state_json::jsonb - 'egress_mode' - 'egress_proxy_config_id')
    || jsonb_build_object('bind_ticket_to_proxy',
        COALESCE(codex_turn_state_json::jsonb -> 'bind_ticket_to_proxy', 'false'::jsonb))
)::text;
