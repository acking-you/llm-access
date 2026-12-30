use llm_access_handoff::Observations;

use super::*;

const USAGE: &str = "llm-usage-2bc857c4-4ce8-45fa-8a15-a591bdf11a34";
const MODEL: &str = "claude-opus-5-6";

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
