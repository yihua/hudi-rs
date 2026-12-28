use hudi_core::table::Table;
use hudi_core::timeline::instant::{Action, State};
use hudi_core::timeline::selector::TimelineSelector;

const ON: [(&str, &str); 1] = [("hoodie.internal.timeline.archived.enabled", "true")];

#[tokio::test]
async fn read_1411() {
    let out = std::env::var("OUT_1411").unwrap();
    let who = std::env::var("WHO").unwrap();
    for name in ["old", "switched"] {
        let table = Table::new_with_options(&format!("{out}/{name}"), ON).await.unwrap();
        let timeline = table.get_timeline();
        match timeline.get_archived_instants(false).await {
            Ok(v) => {
                let mut l: Vec<String> = v.iter().filter(|i| i.state == State::Completed)
                    .map(|i| format!("{} {}", i.requested_time, i.action.as_ref())).collect();
                l.sort(); l.dedup();
                println!("P1411 {who} {name} archived {} {}", l.len(), l.join(","));
            }
            Err(e) => println!("P1411 {who} {name} archived ERROR {}", e.to_string().replace('\n', " ")),
        }
        let start = std::fs::read_to_string(format!("{out}/{name}.start")).unwrap();
        let selector = TimelineSelector::actions_in_range(&[Action::Commit, Action::DeltaCommit, Action::ReplaceCommit],
            &[State::Completed], table.hudi_configs.clone(), Some(start.trim()), None).unwrap();
        match timeline.load_instants(&selector, false).await {
            Ok(v) => {
                let l: Vec<String> = v.iter().map(|i| format!("{} {}", i.requested_time, i.action.as_ref())).collect();
                println!("P1411 {who} {name} from {} loaded {} {}", start.trim(), l.len(), l.join(","));
            }
            Err(e) => println!("P1411 {who} {name} from {} ERROR {}", start.trim(), e.to_string().replace('\n', " ")),
        }
    }
}
