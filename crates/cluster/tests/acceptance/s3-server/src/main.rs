//! `packs-s3-server <root dir> <port> <access key> <secret key>`: a bucket is a directory of
//! the root. Lab code (see Cargo.toml).
//!
//! A scenario's faults, each once, by a file in the root: `tear-next-pack-put`, the next PUT
//! of a pack is stored cut to half its bytes and answered as written (a torn PUT);
//! `lose-next-pack-put`, it is stored whole and answered 500 (its answer lost).
use hyper::service::Service;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    anyhow::ensure!(
        a.len() == 5,
        "usage: packs-s3-server <root dir> <port> <access key> <secret key>"
    );
    let root = PathBuf::from(&a[1]);
    let fs = s3s_fs::FileSystem::new(&a[1]).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let mut b = s3s::service::S3ServiceBuilder::new(fs);
    b.set_auth(s3s::auth::SimpleAuth::from_single(
        a[3].as_str(),
        a[4].as_str(),
    ));
    let service = b.build();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", a[2].parse()?)).await?;
    let http = Builder::new(TokioExecutor::new());
    loop {
        let (socket, _) = listener.accept().await?;
        socket.set_nodelay(true)?;
        let (service, root) = (service.clone(), root.clone());
        let faulty = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
            let (service, root) = (service.clone(), root.clone());
            async move {
                let pack = req.method() == hyper::Method::PUT && req.uri().path().contains("/pack/");
                let fault = ["tear-next-pack-put", "lose-next-pack-put"]
                    .into_iter()
                    .find(|f| pack && std::fs::remove_file(root.join(f)).is_ok());
                let file = root.join(req.uri().path().trim_start_matches('/'));
                let resp = Service::call(&service, req)
                    .await
                    .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
                match fault {
                    Some("tear-next-pack-put") if resp.status().is_success() => {
                        let f = std::fs::OpenOptions::new().write(true).open(&file)?;
                        f.set_len(f.metadata()?.len() / 2)?;
                    }
                    Some(_) => {
                        let lost = hyper::Response::builder().status(500);
                        return Ok(lost.body(s3s::Body::empty()).unwrap());
                    }
                    None => {}
                }
                Ok::<_, std::io::Error>(resp)
            }
        });
        let conn = http.serve_connection(TokioIo::new(socket), faulty).into_owned();
        tokio::spawn(async move {
            let _ = conn.await;
        });
    }
}
