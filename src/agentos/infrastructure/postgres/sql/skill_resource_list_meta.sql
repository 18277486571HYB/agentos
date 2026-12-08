-- 列出 Skill 的全部资源元数据（不含 content 正文，避免列表场景触发 TOAST 全文传输）
-- 参数：$1=skill_id(UUID 文本), $2=tenant_id
SELECT path,
       char_length(content) AS char_count,
       CASE
           WHEN content = '' THEN 0
           ELSE char_length(content) - char_length(replace(content, E'\n', '')) + 1
       END AS line_count,
       content_hash
FROM skill_resources
WHERE skill_id = $1::uuid
  AND tenant_id IN ($2, '__platform__')
ORDER BY path ASC;
