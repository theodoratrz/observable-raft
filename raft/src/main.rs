pub mod raft {
    tonic::include_proto!("raft");
}

mod node;
mod types;
mod log;

fn main() {
    let nodes = vec![1, 2, 3];
    let mut node = node::Node::new(1, nodes);
    
    println!("Node ID: {}, Term: {}, Role: {:?}, Voted For: {:?}, Commit Index: {}", 
        node.id(), node.current_term(), node.role(), node.voted_for(), node.commit_index());
    
    node.become_candidate();
    println!("After becoming candidate: {:?}", node.role());
    
    node.become_leader();
    println!("After becoming leader: {:?}", node.role());
}