INSERT INTO agents (id, tenant_id, name, slug, description, status, created_at, updated_at)
SELECT '33333333-3333-4333-8333-333333333333', 'tenant-demo', 'AgentOS Debug Agent', 'tenant-debug-agent', 'Built-in agent for local console debugging', 'active', NOW(), NOW()
WHERE NOT EXISTS (SELECT 1 FROM agents WHERE slug = 'tenant-debug-agent' AND tenant_id = 'tenant-demo');

INSERT INTO agent_versions (id, agent_id, tenant_id, version_number, instructions, model_config, tool_names, skill_names, published, created_at)
SELECT '44444444-4444-4444-8444-444444444444', '33333333-3333-4333-8333-333333333333', 'tenant-demo', 1,
       'You are the AgentOS debugging assistant. Answer briefly and helpfully.',
       '{"provider":"local","model":"debug-echo","max_steps":10}',
       ARRAY['system.current_time','system.generate_uuid','document.chunk_text','text.truncate'],
       ARRAY[]::text[], TRUE, NOW()
WHERE NOT EXISTS (SELECT 1 FROM agent_versions WHERE id = '44444444-4444-4444-8444-444444444444');
