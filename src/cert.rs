use crate::{transport, Error};
use quinn::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use quinn::rustls::RootCertStore;
use quinn::{ClientConfig, Endpoint, ServerConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

type Pair = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

fn with_cert((chain, key): Pair) -> Result<ServerConfig, Error> {
    let mut config = ServerConfig::with_single_cert(chain, key)?;
    config.transport_config(transport());
    Ok(config)
}

/// 정식 인증서와 열쇠(PEM)로 만든 서버 설정
pub fn from_pem(files: &[PathBuf; 2]) -> Result<ServerConfig, Error> {
    with_cert(pem_pair(files)?)
}

pub(crate) fn pem_pair([chain, key]: &[PathBuf; 2]) -> Result<Pair, Error> {
    let fail = |p: &PathBuf, e| format!("{}: {e}", p.display());
    let certs = CertificateDer::pem_file_iter(chain).and_then(Iterator::collect).map_err(|e| fail(chain, e))?;
    Ok((certs, PrivateKeyDer::from_pem_file(key).map_err(|e| fail(key, e))?))
}

/// 이름이 localhost인 개발용 인증서(DER). 한 번 만든 것을 계속 써서, 서버를 다시 켜도 받아 둔 인증서로 접속할 수 있다.
pub fn dev_cert(cert_file: &Path, key_file: &Path) -> Result<ServerConfig, Error> {
    with_cert(dev_pair(cert_file, key_file)?)
}

pub(crate) fn dev_pair(cert_file: &Path, key_file: &Path) -> Result<Pair, Error> {
    let saved = || -> Result<Pair, Error> {
        let pair: Pair = (vec![std::fs::read(cert_file)?.into()], std::fs::read(key_file)?.try_into()?);
        with_cert((pair.0.clone(), pair.1.clone_key()))?;
        Ok(pair)
    };
    saved().or_else(|_| {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let (cert, key) = (made.cert.der().clone(), made.signing_key.serialize_der());
        std::fs::write(key_file, &key)?;
        std::fs::write(cert_file, &cert)?;
        Ok((vec![cert], key.try_into()?))
    })
}

/// 이 인증서(DER)만 믿는 클라이언트 설정
pub fn trust(cert: Vec<u8>) -> Result<ClientConfig, Error> {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(cert))?;
    let mut config = ClientConfig::with_root_certificates(Arc::new(roots))?;
    config.transport_config(transport());
    Ok(config)
}

/// 인증서 파일이 갱신되면 서버를 끄지 않고 바꾼다. 이미 접속한 사람은 그대로 둔다. 끝나지 않으므로 spawn해서 쓴다.
pub async fn follow_cert(endpoint: Endpoint, files: [PathBuf; 2], every: Duration) {
    let changed = || files.each_ref().map(|p| p.metadata().and_then(|m| m.modified()).ok());
    let mut last = changed();
    loop {
        tokio::time::sleep(every).await;
        let now = changed();
        if now == last {
            continue;
        }
        match from_pem(&files) {
            Ok(config) => {
                endpoint.set_server_config(Some(config));
                last = now;
                println!("새 인증서를 적용했습니다");
            }
            // 두 파일 중 하나만 바뀐 순간일 수 있으니 다음에 다시 본다
            Err(e) => eprintln!("새 인증서를 읽지 못해 옛 것을 계속 씁니다: {e}"),
        }
    }
}
