use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() {
    let handle = tokio::spawn(async {
        sleep(Duration::from_secs(3)).await;
        println!("Task finished");
    });

    println!("Main continues");

    handle.await.unwrap();

    println!("Main finished");
}