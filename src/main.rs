use std::sync::{Arc,RwLock};
use rand::rngs::StdRng;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use rand::{Rng,SeedableRng};


#[derive(Debug,Clone)]
struct Transation{
    id: u64,
    amount: u64,
}


struct Ledger{
    balance:u64,
    blocks_mined:u64
}

fn mine_block(tx_count:usize){
    let mut _hash=0;
    for i in 0..1_000_000*tx_count{
        _hash=i*2;
    }
}
#[tokio::main]
async fn main(){
    println!("started mini-validator");
    let ledger=Arc::new(RwLock::new(Ledger{
        balance:0,
        blocks_mined:0
    }));
    let (tx_sender,mut tx_receiver)=mpsc::channel::<Transation>(100);
    let miner_ledger=Arc::clone(&ledger);



    tokio::spawn(async move{
        println!("Miner initalised and waiting for transactions");


        while let Some(transaction) = tx_receiver.recv().await {
            
            println!("   -> Miner received Tx #{}: +${}", transaction.id, transaction.amount);

            
            let heavy_task = tokio::task::spawn_blocking( || {
                mine_block(1); // Simulate mining 1 transaction
            });
            
            heavy_task.await.unwrap();

            {
                let mut state = miner_ledger.write().unwrap();
                state.balance += transaction.amount;
                state.blocks_mined += 1;
                println!("      ✅ Block Mined! New Balance: ${}", state.balance);
            }
        }


    });



    let mut user_handles=vec![];
    for user_id in 1..5{
        let my_sender=tx_sender.clone();
        let handle=tokio::spawn(async move {
            let mut rng=StdRng::from_entropy();
            for i in 1..=3{
                let amount=rng.gen_range(1..100);
                let transaction=Transation{
                    id:user_id*10+i,
                    amount
                };
                if let Err(e)=my_sender.send(transaction).await{
                    println!("Error sending transaction: {}", e);
                    return;
                }

                sleep(Duration::from_millis(rng.gen_range(1..100))).await;
            }
        });
        user_handles.push(handle);
    }
    drop(tx_sender);
    let monitor_ledger = Arc::clone(&ledger);
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(800)).await;
            let state = monitor_ledger.read().unwrap();
            println!("[MONITOR] Current Chain State: ${} across {} blocks", state.balance, state.blocks_mined);
        }
    });


    
    for h in user_handles {
        h.await.unwrap();
    }
    
    sleep(Duration::from_secs(1)).await;
    
    println!(" Simulation Finished.");
}
