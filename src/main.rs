use sonus::receiver::receiver;
use sonus::sender::sender;

#[tokio::main]
async fn main() {
    tokio::spawn(async move {
        receiver().await;
    });

    sender().await;
}
