//! wss TOFU（Trust On First Use）证书校验层。
//!
//! 云端实例常以自签证书（无域名/IP 直连形态）提供 wss 服务，系统信任链校验必然
//! 失败。本模块实现 SSH known_hosts 同款模型：
//!
//! - **严格模式**（`strict`，主连接用）：已固定（pin）指纹匹配 **或** 系统信任链
//!   通过 → 放行；否则拒绝并把指纹/目标交给使用方（cloud-tunnel 状态机挂起等待
//!   `tunnel/trustCert` 人工确认，绝不自动信任）。
//! - **宽松模式**（`lenient_salt`，fetch_salt 专用）：pin 匹配或系统通过优先，
//!   都不满足时仍放行——salt 是协议层公开值（prepare 无需认证即可获取），伪造
//!   salt 只会导致派生值错误 → 登录失败（fail-closed），不构成泄密面；宽松换取
//!   新设备首配无鸡生蛋问题（先存配置 → 主连接拒绝 → 信任 → 再设密码也行得通，
//!   但免强求顺序）。
//!
//! 指纹 = 服务端叶子证书 DER 的 SHA-256（小写 hex，64 字符）。pin 匹配路径
//! **不校验有效期**（对齐 SSH pin 语义：自签长周期证书因过期锁死隧道无意义，
//! 有效期由系统信任链路径自行把关）。
//!
//! 服务端将来升级为正式 CA 证书（Let's Encrypt 等）时无需清除 pin：系统信任链
//! 路径会直接放行（pin 不匹配不再阻塞）。

use std::sync::{Arc, Mutex, RwLock};

use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, Error, RootCertStore, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use sha2::{Digest, Sha256};

/// 证书拒绝信息（严格模式拒绝时携带，供使用方提示与人工确认）
#[derive(Debug, Clone)]
pub struct CertRejection {
    /// 服务端叶子证书 SHA-256 指纹（小写 hex）
    pub fingerprint: String,
    /// 本次校验的目标主机（ServerName：域名或 IP）
    pub host: String,
}

/// TOFU 校验器句柄：pin 运行期可更新（trustCert 后免重建连接任务）
pub struct TofuTls {
    verifier: Arc<TofuVerifier>,
    config: Arc<ClientConfig>,
}

impl TofuTls {
    /// 严格模式：pin 匹配或系统信任链通过才放行（主连接）。
    /// `pinned` 为已信任的指纹（hex）；运行期可 `set_pinned` 更新。
    pub fn strict(pinned: Option<String>) -> Self {
        Self::build(pinned, false)
    }

    /// 宽松模式：pin/系统链优先，都不满足仍放行（仅 fetch_salt，见模块注释）。
    pub fn lenient_salt(pinned: Option<String>) -> Self {
        Self::build(pinned, true)
    }

    fn build(pinned: Option<String>, accept_untrusted: bool) -> Self {
        let verifier = Arc::new(TofuVerifier {
            system: system_verifier(),
            pinned: RwLock::new(pinned),
            accept_untrusted,
            rejection: Mutex::new(None),
        });
        let config = Arc::new(
            ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::clone(&verifier) as Arc<dyn ServerCertVerifier>)
                .with_no_client_auth(),
        );
        Self { verifier, config }
    }

    /// 供 tungstenite Connector::Rustls 使用
    pub fn client_config(&self) -> Arc<ClientConfig> {
        Arc::clone(&self.config)
    }

    /// 运行期更新 pin（Some = 信任新指纹，None = 清除信任）
    pub fn set_pinned(&self, pinned: Option<String>) {
        *self.verifier.pinned.write().unwrap() = pinned;
    }

    /// 当前 pin（调试/回显用）
    pub fn pinned(&self) -> Option<String> {
        self.verifier.pinned.read().unwrap().clone()
    }

    /// 连接尝试前清空上次拒绝记录（防陈旧拒绝串扰本次结果）
    pub fn begin_attempt(&self) {
        *self.verifier.rejection.lock().unwrap() = None;
    }

    /// 取走本次连接尝试的证书拒绝信息（连接失败后调用；无拒绝返回 None）
    pub fn take_rejection(&self) -> Option<CertRejection> {
        self.verifier.rejection.lock().unwrap().take()
    }

    /// 直调校验器（仅测试：绕过完整 TLS 握手做校验矩阵）
    #[cfg(test)]
    pub(crate) fn verifier(&self) -> &Arc<TofuVerifier> {
        &self.verifier
    }
}

#[derive(Debug)]
pub(crate) struct TofuVerifier {
    system: Arc<WebPkiServerVerifier>,
    pinned: RwLock<Option<String>>,
    accept_untrusted: bool,
    rejection: Mutex<Option<CertRejection>>,
}

impl ServerCertVerifier for TofuVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let fingerprint = fingerprint_hex(end_entity);
        // 1. pin 匹配（大小写不敏感；不校验有效期，见模块注释）
        if let Some(pinned) = self.pinned.read().unwrap().as_ref() {
            if pinned.eq_ignore_ascii_case(&fingerprint) {
                return Ok(ServerCertVerified::assertion());
            }
        }
        // 2. 系统信任链（正式 CA 证书路径；将来升级正式证书无需清 pin）
        if self
            .system
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
            .is_ok()
        {
            return Ok(ServerCertVerified::assertion());
        }
        // 3. 宽松放行（仅 fetch_salt）
        if self.accept_untrusted {
            return Ok(ServerCertVerified::assertion());
        }
        // 4. 拒绝：记录指纹/目标，等待使用方人工确认
        *self.rejection.lock().unwrap() = Some(CertRejection {
            fingerprint,
            host: server_name.to_str().to_string(),
        });
        Err(Error::General(
            "untrusted certificate (TOFU: awaiting user confirmation)".into(),
        ))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        self.system.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        self.system.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.system.supported_verify_schemes()
    }
}

/// 系统信任链校验器（native roots；加载失败退化为空根集 = 系统路径恒拒，pin 路径不受影响）
fn system_verifier() -> Arc<WebPkiServerVerifier> {
    let mut roots = RootCertStore::empty();
    match rustls_native_certs::load_native_certs() {
        Ok(certs) => {
            for cert in certs {
                let _ = roots.add(cert);
            }
        }
        Err(e) => {
            tracing::warn!("[melon-client] 加载系统根证书失败（仅 pin 路径可用）: {}", e);
        }
    }
    WebPkiServerVerifier::builder(Arc::new(roots))
        .build()
        .unwrap_or_else(|e| panic!("WebPkiServerVerifier 构建失败: {e}"))
}

/// 叶子证书 DER → SHA-256 小写 hex（64 字符）
pub fn fingerprint_hex(end_entity: &CertificateDer<'_>) -> String {
    let digest = Sha256::digest(end_entity.as_ref());
    hex::encode(digest)
}

// ── 单测：指纹计算 + 校验矩阵（真实 TLS 握手往返见 tests/tls.rs）──
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_is_lowercase_hex_sha256_of_der() {
        // 任意字节充当 DER：断言形态与已知向量
        let der = vec![1u8; 32];
        let cert = CertificateDer::from(der.clone());
        let fp = fingerprint_hex(&cert);
        assert_eq!(fp.len(), 64);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        let mut hasher = Sha256::new();
        hasher.update(der);
        assert_eq!(fp, hex::encode(hasher.finalize()));
    }

    #[test]
    fn strict_mode_pin_match_is_case_insensitive() {
        let der = vec![2u8; 16];
        let cert = CertificateDer::from(der);
        let fp = fingerprint_hex(&cert);
        let tls = TofuTls::strict(Some(fp.to_uppercase()));
        // 自签证书（不在系统信任链）+ pin 大写匹配 → 放行
        let r = tls.verifier().verify_server_cert(
            &cert,
            &[],
            &ServerName::try_from("127.0.0.1").unwrap(),
            &[],
            UnixTime::now(),
        );
        assert!(r.is_ok(), "pin 匹配（大小写不敏感）应放行: {:?}", r.err());
        assert!(tls.take_rejection().is_none());
    }

    #[test]
    fn strict_mode_mismatch_rejects_and_records() {
        let der = vec![3u8; 16];
        let cert = CertificateDer::from(der);
        let tls = TofuTls::strict(Some("00".repeat(32)));
        let r = tls.verifier().verify_server_cert(
            &cert,
            &[],
            &ServerName::try_from("melon.example").unwrap(),
            &[],
            UnixTime::now(),
        );
        assert!(r.is_err());
        let rej = tls.take_rejection().expect("拒绝须记录指纹");
        assert_eq!(rej.fingerprint, fingerprint_hex(&cert));
        assert_eq!(rej.host, "melon.example");
    }

    #[test]
    fn lenient_mode_accepts_untrusted() {
        let der = vec![4u8; 16];
        let cert = CertificateDer::from(der);
        let tls = TofuTls::lenient_salt(None);
        let r = tls.verifier().verify_server_cert(
            &cert,
            &[],
            &ServerName::try_from("127.0.0.1").unwrap(),
            &[],
            UnixTime::now(),
        );
        assert!(r.is_ok(), "宽松模式（fetch_salt）应放行自签: {:?}", r.err());
    }

    #[test]
    fn runtime_pin_update_takes_effect() {
        let der = vec![5u8; 16];
        let cert = CertificateDer::from(der);
        let tls = TofuTls::strict(None);
        let name = ServerName::try_from("127.0.0.1").unwrap();
        // 未 pin：拒绝
        assert!(tls.verifier().verify_server_cert(&cert, &[], &name, &[], UnixTime::now()).is_err());
        // 运行期 pin 后放行（trustCert 免重建连接的依据）
        tls.set_pinned(Some(fingerprint_hex(&cert)));
        assert!(tls.verifier().verify_server_cert(&cert, &[], &name, &[], UnixTime::now()).is_ok());
        // 清除 pin 后回拒（distrustCert）
        tls.set_pinned(None);
        assert!(tls.verifier().verify_server_cert(&cert, &[], &name, &[], UnixTime::now()).is_err());
    }
}
