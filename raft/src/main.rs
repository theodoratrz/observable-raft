mod node;
mod types;

fn main() {
    let mut node = node::Node::new(1);
    println!("Node ID: {}, Term: {}, Role: {:?}, Voted For: {:?}, Commit Index: {}", 
        node.id(), node.current_term(), node.role(), node.voted_for(), node.commit_index());

        node.become_candidate();
        println!("After becoming candidate: {:?}", node.role());
        node.become_leader();
        println!("After becoming leader: {:?}", node.role());
}
