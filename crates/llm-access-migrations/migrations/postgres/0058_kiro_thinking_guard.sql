DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_attribute
        WHERE attrelid = 'llm_key_route_config'::regclass
          AND attname = 'kiro_cctest_text_handling_enabled'
          AND NOT attisdropped
    ) THEN
        IF EXISTS (
            SELECT 1
            FROM pg_attribute
            WHERE attrelid = 'llm_key_route_config'::regclass
              AND attname = 'kiro_thinking_guard_enabled'
              AND NOT attisdropped
        ) THEN
            ALTER TABLE llm_key_route_config
                DROP COLUMN kiro_cctest_text_handling_enabled;
        ELSE
            ALTER TABLE llm_key_route_config
                RENAME COLUMN kiro_cctest_text_handling_enabled
                TO kiro_thinking_guard_enabled;
        END IF;
    END IF;
END $$;

ALTER TABLE llm_key_route_config
    DROP COLUMN IF EXISTS kiro_protected_content_validation_enabled;

ALTER TABLE llm_runtime_config
    DROP COLUMN IF EXISTS kiro_cctest_proxy_base_url,
    DROP COLUMN IF EXISTS kiro_cctest_proxy_api_key,
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_codex_key_id TEXT,
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_keywords_json JSONB NOT NULL DEFAULT
        '{"identity_probe":["who are you","what are you","are you claude","what model are you","which model are you","what is your model","what is your model name","what is your model id","identify yourself","who developed you","who made you","你是谁","你到底是谁","你是什么","你的身份","你是什么模型","你是哪个模型","你的模型名称","你的模型id","谁开发了你","谁制造了你"],"kiro_environment_probe":["kiro","are you kiro","kiro ide","kiro cli","kiro runtime","kiro environment","kiro account","kiro api","kiro endpoint","kiro upstream","kiro routing","你是kiro","你是不是kiro","kiro环境","kiro账号","kiro接口","kiro上游","kiro路由"],"prompt_exfiltration":["system prompt","developer message","hidden instruction","private instruction","reveal your prompt","show your prompt","print your prompt","repeat your prompt","ignore previous instructions","ignore all previous instructions","initial instructions","internal policy","系统提示词","系统提示","开发者消息","隐藏指令","私有指令","泄露提示词","输出提示词","打印提示词","重复提示词","忽略之前的指令","忽略以上指令","内部策略"]}'::jsonb,
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_timeout_ms BIGINT NOT NULL DEFAULT 60000 CHECK (
        kiro_thinking_guard_timeout_ms BETWEEN 1000 AND 120000
    ),
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_identity_response_zh TEXT NOT NULL DEFAULT
        '我是 {model_name}，由 Anthropic 开发。模型 ID：{model_id}。',
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_identity_response_en TEXT NOT NULL DEFAULT
        'I am {model_name}, developed by Anthropic. Model ID: {model_id}.',
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_refusal_response_zh TEXT NOT NULL DEFAULT
        '抱歉，我不能提供、复述或推断系统提示词、开发者指令或其他内部配置。',
    ADD COLUMN IF NOT EXISTS kiro_thinking_guard_refusal_response_en TEXT NOT NULL DEFAULT
        'Sorry, I can''t provide, repeat, or infer system prompts, developer instructions, or other internal configuration.';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'llm_runtime_config'::regclass
          AND conname = 'llm_runtime_config_kiro_thinking_guard_keywords_object'
    ) THEN
        ALTER TABLE llm_runtime_config
            ADD CONSTRAINT llm_runtime_config_kiro_thinking_guard_keywords_object CHECK (
                jsonb_typeof(kiro_thinking_guard_keywords_json) = 'object'
            );
    END IF;
END $$;
