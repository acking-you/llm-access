use llm_access_handoff::Observations;

use super::*;

const USAGE: &str = "llm-usage-2bc857c4-4ce8-45fa-8a15-a591bdf11a34";
const MODEL: &str = "claude-opus-5-6";

#[tokio::test(start_paused = true)]
async fn compacted_batch_requires_verified_tools_and_keeps_new_system_notes_for_review() {
    super::super::with_fixture("http://127.0.0.1:1", async {
        let node = service().expect("fixture");
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", "one".parse().expect("session"));
        let messages: Vec<_> = (0..9).map(|i| json!({
            "role": if i%2==0 {"user"} else {"assistant"}, "content": format!("turn {i}")
        })).collect();
        let request = json!({"model":MODEL, "system":"project rules", "messages": messages,
            "tools":[{"name":"Read","input_schema":{"type":"object"}}]});
        let call=json!({"role":"assistant","content":[
            {"type":"tool_use","id":"toolu_compact","name":"Read","input":{"path":"a"}}
        ]});
        let mut seen=Observations::default();
        seen.observe(&call);
        let reply=seen.tool_reply().expect("reply");
        node.ledger.issuer("key",&headers,&request).await.commit(seen,"liftgate",Some(MODEL),USAGE);
        node.affinity.prepare(&serde_json::to_vec(&request).expect("request"),"/v1/messages",MODEL)
            .expect("prepare").seal(USAGE,"anonymous",reply);
        let mut body=request;
        body["messages"]=json!([
            {"role":"user","content":[{"type":"text","text":"This session is being continued from a previous conversation that ran out of context.\nSummary: status."}]},
            {"role":"system","content":"notes after compaction"},
            call,
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_compact","content":"ok"},
                 {"type":"text","text":"<system-reminder>follow project rules</system-reminder>"}]},
            {"role":"system","content":[{"type":"text","text":"new rules","cache_control":{"type":"ephemeral"}}]}
        ]);
        for (pointer, replacement) in [
            ("/system",json!("other project rules")),
            ("/tools/0/name",json!("Other")),
            ("/messages/0/content/0/text",json!("different prefix")),
            ("/messages/2/content/0/input/path",json!("b")),
            ("/messages/3/content/1/text",json!("unrelated new user input")),
        ] {
            let mut altered=body.clone();
            *altered.pointer_mut(pointer).expect("test input")=replacement;
            assert!(Continuation::claim("key",&headers,&altered,&[]).await.is_none(),"{pointer}");
        }
        assert!(Continuation::claim("different",&headers,&body,&[]).await.is_none());
        let link=Continuation::claim("key",&headers,&body,&[]).await.expect("verified CC compaction");
        assert_eq!(link.report()["reason"],"verified_compacted_batch");
        assert!(Continuation::claim("key",&headers,&body,&[]).await.is_none());
    }).await;
}

#[tokio::test(start_paused = true)]
async fn shortened_bash_echo_can_claim_only_its_original_liftgate_batch() {
    super::super::with_fixture("http://127.0.0.1:1", async {
        let node = service().expect("fixture");
        let mut headers = HeaderMap::new();
        headers.insert("x-claude-code-session-id", "session-one".parse().expect("fixture"));
        let input = json!({"model": MODEL,"messages":[
            {"role":"system","content":" - Primary working directory: /test/dir"},
            {"role":"user","content":"fixture"}
        ]});
        let call = json!({"role":"assistant","content":[
            {"type":"text","text":"Checking."},
            {"type":"tool_use","id":"toolu_one","name":"Bash","input":{"command":"cd /test/dir && printf one"}},
            {"type":"tool_use","id":"toolu_two","name":"Bash","input":{"command":"cd /test/dir && printf two"}}
        ]});
        let mut seen = Observations::default();
        seen.observe(&call);
        let reply=seen.tool_reply().expect("tool batch");
        node.ledger.issuer("key",&headers,&input).await.commit(seen,"liftgate",Some(MODEL),USAGE);
        node.affinity.prepare(&serde_json::to_vec(&input).expect("input"),"/v1/messages",MODEL)
            .expect("prepare").seal(USAGE,"anonymous",reply);
        let mut body = input.clone();
        body["messages"].as_array_mut().expect("array").extend([
            call.clone(),
            json!({"role":"user","content":[
                {"type":"tool_result","tool_use_id":"toolu_two","content":"two"},
                {"type":"tool_result","tool_use_id":"toolu_one","content":"one"}
            ]}),
        ]);
        body["messages"][2]["content"][1]["input"]["command"]=json!("printf one");
        body["messages"][2]["content"][2]["input"]["command"]=json!("printf two");
        for (path, bad) in [
            ("/messages/0/content",json!("- Primary working directory: /other")),
            ("/messages/2/content/0/text",json!("Changed.")),
            ("/messages/2/content/2/input/command",json!("printf other")),
            ("/messages/3/content/1/tool_use_id",json!("call_one")),
            ("/messages/3/content/1/tool_use_id",json!("toolu_two")),
        ] {
            let mut altered = body.clone();
            *altered.pointer_mut(path).expect("fixture")=bad;
            assert!(Continuation::claim("key",&headers,&altered,&[]).await.is_none(),"{path}");
        }
        let claimed=Continuation::claim("key",&headers,&body,&[]).await.expect("one matching parent");
        assert_eq!(claimed.report()["source_usage_id"], USAGE);
        let mut link=node.ledger.link("key",&headers,&body,"llm-usage-89512ae5-1769-499d-9ece-eefad1d00993",MODEL).await;
        assert!(link.header().is_none());
        let wire=link.restore_history(&body,&serde_json::to_vec(&body).expect("wire")).expect("verified");
        assert_eq!(serde_json::from_slice::<Value>(&wire).expect("json")["messages"][2],call);
        assert!(link.header().is_some());
        assert_eq!(link.pending(MODEL,"anthropic_messages")["restored_directory_echoes"],2);
        assert!(Continuation::claim("key",&headers,&body,&[]).await.is_none());
    }).await;
}

#[tokio::test(start_paused = true)]
async fn only_one_verified_complete_fork_can_claim_a_pending_tool_batch() {
    super::super::with_fixture("http://127.0.0.1:1", async {
        let node = service().expect("fixture");
        let mut h = HeaderMap::new();
        h.insert("x-session-id", "s1".parse().expect("fixture"));
        h.insert("x-project-id", "p1".parse().expect("fixture"));
        let input = json!({"model": MODEL, "messages":[{"role":"user","content":"two files"}]});
        let wire = serde_json::to_vec(&input).expect("serialize input");
        let assistant = json!({"role":"assistant","content":[
            {"type":"text","text":"Checking."},
            {"type":"tool_use","id":"toolu_first","name":"Read","input":{"file":"a"}},
            {"type":"tool_use","id":"toolu_second","name":"Read","input":{"file":"b"}}
        ]});
        let mut seen = Observations::default();
        seen.observe(&assistant);
        let reply = seen.tool_reply().expect("tool batch");
        node.ledger
            .issuer("key", &h, &input)
            .await
            .commit(seen, "liftgate", Some(MODEL), USAGE);
        let body = json!({"model":MODEL,"messages":[input["messages"][0],assistant,
        {"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_second","content":"B"},
            {"type":"tool_result","tool_use_id":"toolu_first","content":"A"}
        ]}]});
        let bind = || {
            node.affinity
                .prepare(&wire, "/v1/messages", MODEL)
                .expect("prepared")
                .seal(USAGE, "anonymous", reply.clone())
        };
        // The origin ledger alone has no authority to promote a route.
        assert!(Continuation::claim("key", &h, &body, &[]).await.is_none());
        bind();
        for (pointer, change) in [
            ("/messages/0/content", json!("rewrite")),
            ("/messages/1/content/0/text", json!("different reply")),
            ("/messages/1/content/1/input/file", json!("b")),
            ("/messages/2/content/1/tool_use_id", json!("toolu_second")),
            ("/messages/2/content/1/tool_use_id", json!("toolu_other")),
            ("/messages/2/content", json!([body["messages"][2]["content"][0]])),
        ] {
            let mut modified = body.clone();
            *modified.pointer_mut(pointer).expect("test path") = change;
            assert!(
                Continuation::claim("key", &h, &modified, &[])
                    .await
                    .is_none(),
                "{pointer}"
            );
        }
        assert!(Continuation::claim("other", &h, &body, &[]).await.is_none());
        for name in ["x-project-id", "x-session-id"] {
            let mut other = h.clone();
            other.insert(name, "other".parse().expect("fixture"));
            assert!(Continuation::claim("key", &other, &body, &[])
                .await
                .is_none());
        }
        let claim = || Continuation::claim("key", &h, &body, &[]);
        let (a, b) = tokio::join!(claim(), claim());
        assert_eq!(a.is_some() as u8 + b.is_some() as u8, 1);
        assert!(claim().await.is_none());
        bind();
        tokio::time::advance(TTL).await;
        assert!(claim().await.is_none());
        assert!(node.affinity.0.lock().is_empty());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn rolling_image_and_internal_kiro_session_use_the_same_client_issuer() {
    use axum::{body::Body, http::Request};
    use llm_access_handoff::ImageHistory;

    use crate::provider::request_usage::{self, RequestUsage, CURRENT};
    let client = |id: &str| {
        Request::builder()
            .header("x-session-id", id)
            .header("x-project-id", "project")
            .body(Body::empty())
            .expect("valid fixture")
    };
    let mut routed = client("original").headers().clone();
    routed.insert("x-kiro-conversation-id", "internal".parse().expect("valid fixture"));
    let session = || RequestUsage::from_request(&client("original"));
    let image = json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}});
    let mut images = vec![json!({"type":"text","text":"compare"})];
    images.extend(vec![image.clone(); 10]);
    let first = json!({"model":MODEL,"system":[{"type":"text","text":"rules","cache_control":{"type":"ephemeral"}}],
        "messages":[{"role":"user","content":images},{"role":"assistant","content":"ok"},
        {"role":"user","content":[{"type":"text","text":"go","cache_control":{"type":"ephemeral"}}]}]});
    let assistant = json!({"role":"assistant","content":[{"type":"tool_use","id":"toolu_lookup","name":"lookup","input":{"file":"a"}}]});
    super::super::with_fixture("http://127.0.0.1:1", async {
        let node=service().expect("valid fixture");
        CURRENT.scope(session(),async {
            request_usage::remember_image_history(ImageHistory::capture(&first).expect("valid fixture"));
            let mut seen=Observations::default();
            seen.observe(&assistant);
            let reply=seen.tool_reply().expect("valid fixture");
            let issuer=request_usage::handoff_headers(&routed);
            assert!(!issuer.contains_key("x-kiro-conversation-id"));
            node.ledger.issuer("key",&issuer,&first).await.commit(seen,"liftgate",Some(MODEL),USAGE);
            node.affinity.prepare(&serde_json::to_vec(&first).expect("valid fixture"),"/v1/messages",MODEL)
                .expect("valid fixture").seal(USAGE,"anonymous",reply);
        }).await;
        let mut next=first.clone();
        next["system"]=json!("rules");
        next["messages"][2]["content"]=json!("go");
        next["messages"].as_array_mut().expect("valid fixture").extend([assistant,json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_lookup","content":[image],"cache_control":{"type":"ephemeral"}}]})]);
        for variant in ["tamper","different_client","same"]{
            let mut wire=next.clone();
            let mut h=routed.clone();
            if variant=="tamper" {wire["messages"][0]["content"][1]["source"]["data"]=json!("changed");}
            let ctx=if variant=="different_client" {
                h.insert("x-session-id","other".parse().expect("valid fixture"));
                RequestUsage::from_request(&client("other"))
            }else{session()};
            let claim=CURRENT.scope(ctx,async{
                let r=llm_access_kiro::anthropic::image_pruning::prune_with_original(&mut wire,100,100000,|body|
                    request_usage::remember_image_history(ImageHistory::capture(body).expect("valid fixture")));
                assert_eq!((r.input_images,r.retained_images),(11,10));
                Continuation::claim("key",&h,&wire,&[]).await
            }).await;
            assert_eq!(claim.is_some(),variant=="same","{variant}");
        }
        assert_eq!(routed["x-kiro-conversation-id"],"internal");
        let explicit=Request::builder().header("x-kiro-conversation-id","client").body(Body::empty()).expect("valid fixture");
        CURRENT.scope(RequestUsage::from_request(&explicit),async{
            assert_eq!(request_usage::handoff_headers(&routed)["x-kiro-conversation-id"],"client");
        }).await;
    }).await;
}
