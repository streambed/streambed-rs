/// Taken from https://github.com/seanmonstar/reqwest/blob/master/tests/support/server.rs
use std::convert::Infallible;
use std::future::Future;
use std::net;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use hyper::{
    body::{Body, Incoming},
    service::service_fn,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::{conn::auto, graceful::GracefulShutdown},
};
use tokio::{net::TcpListener, runtime, sync::oneshot, task::JoinSet};

pub use http::Response;

pub struct Server {
    addr: net::SocketAddr,
    panic_rx: std_mpsc::Receiver<()>,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl Server {
    pub fn addr(&self) -> net::SocketAddr {
        self.addr
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }

        if !::std::thread::panicking() {
            self.panic_rx
                .recv_timeout(Duration::from_secs(3))
                .expect("test server should not panic");
        }
    }
}

pub fn http<F, Fut, B>(func: F) -> Server
where
    F: Fn(http::Request<Incoming>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = http::Response<B>> + Send + 'static,
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (addr_tx, addr_rx) = std_mpsc::channel();
    let (panic_tx, panic_rx) = std_mpsc::channel();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
    let tname = format!(
        "test({})-support-server",
        thread::current().name().unwrap_or("<unknown>")
    );
    thread::Builder::new()
        .name(tname)
        .spawn(move || {
            let rt = runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("new rt");
            rt.block_on(async move {
                let listener = TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0))
                    .await
                    .expect("bind test server");
                addr_tx.send(listener.local_addr().unwrap()).unwrap();

                let shutdown = GracefulShutdown::new();
                let mut connections = JoinSet::new();
                loop {
                    let socket = tokio::select! {
                        _ = &mut shutdown_rx => break,
                        result = listener.accept() => result.expect("accept test connection").0,
                        Some(result) = connections.join_next() => {
                            result.expect("test connection panicked");
                            continue;
                        }
                    };
                    let func = func.clone();
                    let watcher = shutdown.watcher();
                    connections.spawn(async move {
                        let service = service_fn(move |req| {
                            let fut = func(req);
                            async move { Ok::<_, Infallible>(fut.await) }
                        });
                        let builder = auto::Builder::new(TokioExecutor::new());
                        let conn = builder.serve_connection(TokioIo::new(socket), service);
                        if let Err(err) = watcher.watch(conn).await {
                            log::debug!("test connection closed with error: {err}");
                        }
                    });
                }
                drop(listener);
                shutdown.shutdown().await;
                while let Some(result) = connections.join_next().await {
                    result.expect("test connection panicked");
                }
            });
            let _ = panic_tx.send(());
        })
        .expect("thread spawn");

    Server {
        addr: addr_rx.recv().expect("test server should start"),
        panic_rx,
        shutdown_tx: Some(shutdown_tx),
    }
}
