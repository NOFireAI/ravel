-- The 92 searchbench statements for Ravel's /api/v1/sql, in upstream order,
-- each under its upstream tag line. One statement per line: the driver reads
-- this file line by line.
--
-- Translation rules (see README.md):
--   token, all-token, any-token and phrase predicates become has_word(body,
--   '<literal>') terms joined by AND / OR / NOT; a phrase is one multi-word
--   has_word literal.
--   Token-level regexp, prefix, suffix and substring predicates become
--   regexp_like(body, ..., 'i') anchored to the RLOG tokenizer's token
--   boundaries: a token is a maximal run of Unicode alphanumerics, the class
--   [\p{Alphabetic}\p{N}]. A token starts at the start of the text or after a
--   character outside the class, and ends at the end of the text or before
--   one. The substring statement (Q27) needs no anchor: a match of letters
--   only cannot cross a token boundary.
--   The minute bucket is date_trunc('minute', ts); the service and scope are
--   the declared columns "service.name" and "scope.name"; a non-empty trace
--   id is trace_id IS NOT NULL.
-- 26 statements are UNSUPPORTED: Q33-Q53 (no relevance ranking), Q22, Q23,
-- Q24 and Q59 (per-token edit distance needs a token-split function the SQL
-- surface does not have) and Q13 (no word-distance predicate).

-- Q01 task=count filter=term freq=hi
SELECT count(*) FROM logs WHERE has_word(body, 'error');
-- Q02 task=count filter=term freq=lo
SELECT count(*) FROM logs WHERE has_word(body, 'payment');
-- Q03 task=count filter=and freq=hi (AND, 2 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'failed') AND has_word(body, 'order');
-- Q04 task=count filter=and freq=hi (AND, 4 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'failed') AND has_word(body, 'charge') AND has_word(body, 'card') AND has_word(body, 'cache');
-- Q05 task=count filter=and freq=lo (AND, 8 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'failed') AND has_word(body, 'send') AND has_word(body, 'order') AND has_word(body, 'confirmation') AND has_word(body, 'email') AND has_word(body, 'service') AND has_word(body, 'expected') AND has_word(body, 'post');
-- Q06 task=count filter=or freq=hi (OR, 2 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed');
-- Q07 task=count filter=or freq=hi (OR, 4 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'connection') OR has_word(body, 'request') OR has_word(body, 'conversion') OR has_word(body, 'post');
-- Q08 task=count filter=or freq=mid (OR, 8 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'payment') OR has_word(body, 'exception') OR has_word(body, 'refused') OR has_word(body, 'send') OR has_word(body, 'confirmation') OR has_word(body, 'email') OR has_word(body, 'expected') OR has_word(body, 'deadline');
-- Q09 task=count filter=or,minmatch freq=hi (>=2 of 4)
SELECT count(*) FROM logs WHERE (has_word(body, 'error') AND has_word(body, 'failed')) OR (has_word(body, 'error') AND has_word(body, 'charge')) OR (has_word(body, 'error') AND has_word(body, 'cache')) OR (has_word(body, 'failed') AND has_word(body, 'charge')) OR (has_word(body, 'failed') AND has_word(body, 'cache')) OR (has_word(body, 'charge') AND has_word(body, 'cache'));
-- Q10 task=count filter=phrase freq=mid (phrase, 2 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'place order');
-- Q11 task=count filter=phrase freq=mid (phrase, 4 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'failed to place order');
-- Q12 task=count filter=phrase freq=lo (phrase, 8 tokens)
SELECT count(*) FROM logs WHERE has_word(body, 'post to email service expected 200 got 500');
-- Q13 task=count filter=phrase,proximity freq=hi (failed within 2 of order)
UNSUPPORTED: proximity -- no word-distance predicate
-- Q14 task=count filter=phrase,or freq=hi (phrase OR term)
SELECT count(*) FROM logs WHERE has_word(body, 'failed to place order') OR has_word(body, 'charge');
-- Q15 task=count filter=phrase,and freq=mid (phrase AND term)
SELECT count(*) FROM logs WHERE has_word(body, 'failed to place order') AND has_word(body, 'charge');
-- Q16 task=count filter=regexp freq=hi (charg.*)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i');
-- Q17 task=count filter=regexp freq=hi (ord.*)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])ord', 'i');
-- Q18 task=count filter=regexp freq=mid (conn.*)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])conn', 'i');
-- Q19 task=count filter=regexp freq=hi (single-char wildcard mid: c.che -> cache)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])c[\p{Alphabetic}\p{N}]che([^\p{Alphabetic}\p{N}]|$)', 'i');
-- Q20 task=count filter=prefix freq=mid (conn)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])conn', 'i');
-- Q21 task=count filter=prefix freq=hi (charg)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i');
-- Q22 task=count filter=fuzzy freq=mid (levenshtein distance 1)
UNSUPPORTED: fuzzy -- per-token edit distance needs a token-split function
-- Q23 task=count filter=fuzzy freq=mid (levenshtein distance 2)
UNSUPPORTED: fuzzy -- per-token edit distance needs a token-split function
-- Q24 task=count filter=fuzzy,prefix freq=mid (levenshtein-2 AND prefix, same 'conn' root)
UNSUPPORTED: fuzzy -- per-token edit distance needs a token-split function
-- Q25 task=count filter=like freq=mid (prefix wildcard conn%)
SELECT count(*) FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])conn', 'i');
-- Q26 task=count filter=like freq=hi (suffix wildcard %tion)
SELECT count(*) FROM logs WHERE regexp_like(body, 'tion([^\p{Alphabetic}\p{N}]|$)', 'i');
-- Q27 task=count filter=like freq=mid (middle wildcard %nnec%)
SELECT count(*) FROM logs WHERE regexp_like(body, 'nnec', 'i');
-- Q28 task=count filter=and,negation freq=hi (error but NOT cache)
SELECT count(*) FROM logs WHERE has_word(body, 'error') AND NOT has_word(body, 'cache');
-- Q29 task=count filter=or,negation freq=hi (error/failed, excluding charge)
SELECT count(*) FROM logs WHERE (has_word(body, 'error') OR has_word(body, 'failed')) AND NOT has_word(body, 'charge');
-- Q30 task=count filter=term,window freq=hi (term + Timestamp BETWEEN 6h)
SELECT count(*) FROM logs WHERE has_word(body, 'error') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00';
-- Q31 task=count filter=and,window freq=hi (term + service + Timestamp BETWEEN 6h)
SELECT count(*) FROM logs WHERE "service.name" = 'frontend' AND has_word(body, 'failed') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00';
-- Q32 task=count filter=or,window freq=mid (8-token OR within a BETWEEN 6h window)
SELECT count(*) FROM logs WHERE (has_word(body, 'payment') OR has_word(body, 'exception') OR has_word(body, 'refused') OR has_word(body, 'send') OR has_word(body, 'confirmation') OR has_word(body, 'email') OR has_word(body, 'expected') OR has_word(body, 'deadline')) AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00';
-- Q33 task=top_k filter=term freq=hi
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q34 task=top_k filter=term freq=mid
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q35 task=top_k filter=term freq=lo
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q36 task=top_k filter=and freq=hi (AND, 2 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q37 task=top_k filter=and freq=hi (AND, 4 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q38 task=top_k filter=and freq=lo (AND, 8 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q39 task=top_k filter=or freq=hi (OR, 2 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q40 task=top_k filter=or freq=hi (OR, 4 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q41 task=top_k filter=or freq=mid (OR, 8 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q42 task=top_k filter=or,minmatch freq=hi (>=2 of 4)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q43 task=top_k filter=phrase freq=mid (phrase, 2 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q44 task=top_k filter=phrase freq=mid (phrase, 4 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q45 task=top_k filter=phrase freq=lo (phrase, 8 tokens)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q46 task=top_k filter=regexp freq=mid (conn.*)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q47 task=top_k filter=prefix freq=hi (charg)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q48 task=top_k filter=fuzzy freq=mid (levenshtein distance 1)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q49 task=top_k filter=fuzzy freq=mid (levenshtein distance 2)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q50 task=top_k filter=like freq=mid (prefix wildcard conn%)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q51 task=top_k filter=phrase,or freq=hi (phrase OR term)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q52 task=top_k filter=and,negation freq=hi (error but NOT cache)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q53 task=top_k filter=and,window freq=hi (term + service + Timestamp BETWEEN 6h)
UNSUPPORTED: top_k BM25 -- no relevance ranking
-- Q54 task=group_by filter=or freq=hi (key=SeverityText, ordered)
SELECT severity_text, count(*) AS cnt FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed') GROUP BY severity_text ORDER BY cnt DESC;
-- Q55 task=group_by filter=term freq=hi (key=SeverityText, ordered)
SELECT severity_text, count(*) AS cnt FROM logs WHERE has_word(body, 'charge') GROUP BY severity_text ORDER BY cnt DESC;
-- Q56 task=group_by filter=and freq=hi (key=SeverityText, NO order by)
SELECT severity_text, count(*) AS cnt FROM logs WHERE has_word(body, 'failed') AND has_word(body, 'order') GROUP BY severity_text;
-- Q57 task=group_by filter=or freq=hi (key=ScopeName, top 20 ordered)
SELECT "scope.name", count(*) AS cnt FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed') GROUP BY "scope.name" ORDER BY cnt DESC LIMIT 20;
-- Q58 task=group_by filter=regexp freq=hi (key=ScopeName)
SELECT "scope.name", count(*) AS cnt FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i') GROUP BY "scope.name" ORDER BY cnt DESC LIMIT 20;
-- Q59 task=group_by filter=fuzzy freq=mid (key=ScopeName)
UNSUPPORTED: fuzzy -- per-token edit distance needs a token-split function
-- Q60 task=group_by filter=or freq=hi (key=ScopeName, NO order by)
SELECT "scope.name", count(*) AS cnt FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed') GROUP BY "scope.name";
-- Q61 task=group_by filter=term freq=hi (key=minute)
SELECT date_trunc('minute', ts) AS minute, count(*) AS cnt FROM logs WHERE has_word(body, 'error') GROUP BY minute ORDER BY minute;
-- Q62 task=group_by filter=and freq=hi (key=minute)
SELECT date_trunc('minute', ts) AS minute, count(*) AS cnt FROM logs WHERE has_word(body, 'failed') AND has_word(body, 'order') GROUP BY minute ORDER BY minute;
-- Q63 task=group_by filter=phrase freq=mid (key=minute)
SELECT date_trunc('minute', ts) AS minute, count(*) AS cnt FROM logs WHERE has_word(body, 'failed to place order') GROUP BY minute ORDER BY minute;
-- Q64 task=group_by filter=or freq=hi (key=minute)
SELECT date_trunc('minute', ts) AS minute, count(*) AS cnt FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed') OR has_word(body, 'charge') GROUP BY minute ORDER BY minute;
-- Q65 task=group_by filter=term freq=hi (key=minute, NO order by)
SELECT date_trunc('minute', ts) AS minute, count(*) AS cnt FROM logs WHERE has_word(body, 'error') GROUP BY minute;
-- Q66 task=group_by filter=and freq=hi (key=SeverityText, Body term + indexed service)
SELECT severity_text, count(*) AS cnt FROM logs WHERE "service.name" = 'frontend' AND has_word(body, 'failed') GROUP BY severity_text ORDER BY cnt DESC;
-- Q67 task=group_by filter=or freq=hi (two keys: SeverityText, ScopeName)
SELECT severity_text, "scope.name", count(*) AS cnt FROM logs WHERE has_word(body, 'error') OR has_word(body, 'failed') GROUP BY severity_text, "scope.name" ORDER BY cnt DESC LIMIT 20;
-- Q68 task=recent filter=and,window freq=hi (recent failed-order logs from checkout)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'checkout' AND has_word(body, 'failed') AND has_word(body, 'order') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' ORDER BY ts DESC LIMIT 100;
-- Q69 task=recent filter=or,window freq=hi (recent error/failed/charge, severity>=warn)
SELECT ts, "service.name", severity_text, body FROM logs WHERE (has_word(body, 'error') OR has_word(body, 'failed') OR has_word(body, 'charge')) AND severity_num >= 13 AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' ORDER BY ts DESC LIMIT 100;
-- Q70 task=recent filter=term,window freq=hi (recent error logs in a 6h window)
SELECT ts, "service.name", severity_text, body FROM logs WHERE has_word(body, 'error') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' ORDER BY ts DESC LIMIT 100;
-- Q71 task=recent filter=phrase,window freq=mid (recent 'failed to place order')
SELECT ts, "service.name", severity_text, body FROM logs WHERE has_word(body, 'failed to place order') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' ORDER BY ts DESC LIMIT 100;
-- Q72 task=recent filter=and,window freq=hi (recent payment charges)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'payment' AND has_word(body, 'charge') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' ORDER BY ts DESC LIMIT 100;
-- Q73 task=recent filter=window (pure time-series tail: recent cart logs, no text search)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'cart' AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' ORDER BY ts DESC LIMIT 100;
-- Q74 task=recent filter=regexp,window freq=hi (recent charg* logs in a 6h window)
SELECT ts, "service.name", severity_text, body FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' ORDER BY ts DESC LIMIT 100;
-- Q75 task=recent filter=or,window freq=mid (recent connection/request/conversion logs)
SELECT ts, "service.name", severity_text, body FROM logs WHERE (has_word(body, 'connection') OR has_word(body, 'request') OR has_word(body, 'conversion')) AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' ORDER BY ts DESC LIMIT 100;
-- Q76 task=recent filter=and,window freq=hi (checkout failed&order, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'checkout' AND has_word(body, 'failed') AND has_word(body, 'order') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' LIMIT 100;
-- Q77 task=recent filter=or,window freq=hi (error/failed/charge sev>=warn, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE (has_word(body, 'error') OR has_word(body, 'failed') OR has_word(body, 'charge')) AND severity_num >= 13 AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' LIMIT 100;
-- Q78 task=recent filter=term,window freq=hi (error 6h, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE has_word(body, 'error') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' LIMIT 100;
-- Q79 task=recent filter=phrase,window freq=mid (failed to place order 6h, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE has_word(body, 'failed to place order') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' LIMIT 100;
-- Q80 task=recent filter=and,window freq=hi (payment charges, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'payment' AND has_word(body, 'charge') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' LIMIT 100;
-- Q81 task=recent filter=window (cart tail, NO order by, no text search)
SELECT ts, "service.name", severity_text, body FROM logs WHERE "service.name" = 'cart' AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' LIMIT 100;
-- Q82 task=recent filter=regexp,window freq=hi (charg.* 6h, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i') AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 06:00:00' LIMIT 100;
-- Q83 task=recent filter=or,window freq=mid (connection/request/conversion, NO order by)
SELECT ts, "service.name", severity_text, body FROM logs WHERE (has_word(body, 'connection') OR has_word(body, 'request') OR has_word(body, 'conversion')) AND ts BETWEEN TIMESTAMP '2025-09-23 00:00:00' AND TIMESTAMP '2025-09-23 00:30:00' LIMIT 100;
-- Q84 task=join filter=term freq=hi (frontend 'failed' traces that also involve payment)
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND a."service.name" = 'frontend' AND has_word(a.body, 'failed') AND b."service.name" = 'payment';
-- Q85 task=join filter=or freq=hi
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND (has_word(a.body, 'error') OR has_word(a.body, 'failed')) AND b."service.name" = 'payment';
-- Q86 task=join filter=phrase freq=mid
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND has_word(a.body, 'failed to place order') AND b."service.name" = 'payment';
-- Q87 task=join filter=regexp freq=hi
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND regexp_like(a.body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i') AND b."service.name" = 'frontend';
-- Q88 task=join filter=and freq=hi (failed&order traces that also involve cart)
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND has_word(a.body, 'failed') AND has_word(a.body, 'order') AND b."service.name" = 'cart';
-- Q89 task=join filter=or freq=mid
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND (has_word(a.body, 'connection') OR has_word(a.body, 'request')) AND b."service.name" = 'frontend';
-- Q90 task=join filter=and freq=hi
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND has_word(a.body, 'charge') AND has_word(a.body, 'request') AND b."service.name" = 'frontend';
-- Q91 task=join filter=term freq=hi
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND has_word(a.body, 'order') AND b."service.name" = 'payment';
-- Q92 task=join filter=prefix freq=hi
SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b ON a.trace_id = b.trace_id WHERE a.trace_id IS NOT NULL AND regexp_like(a.body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i') AND b."service.name" = 'frontend';
