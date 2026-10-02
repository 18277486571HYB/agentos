INSERT INTO agents (id, tenant_id, name, slug, description, status, created_at, updated_at)
SELECT '11111111-1111-4111-8111-111111111111', '__platform__', 'AgentOS Debug Agent', 'builtin-debug-agent', 'Built-in agent for local console debugging', 'active', NOW(), NOW()
WHERE NOT EXISTS (SELECT 1 FROM agents WHERE slug = 'builtin-debug-agent');

INSERT INTO agent_versions (id, agent_id, tenant_id, version_number, instructions, model_config, tool_names, skill_names, published, created_at)
SELECT '22222222-2222-4222-8222-222222222222', '11111111-1111-4111-8111-111111111111', '__platform__', 1,
       'You are the AgentOS debugging assistant. Answer briefly and helpfully.',
       '{"provider":"local","model":"debug-echo","max_steps":10}',
       ARRAY['system.current_time','system.generate_uuid','document.chunk_text','text.truncate'],
       ARRAY[]::text[], TRUE, NOW()
WHERE NOT EXISTS (SELECT 1 FROM agent_versions WHERE id = '22222222-2222-4222-8222-222222222222');
