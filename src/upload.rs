//! Upload-response integration for RTMP ingest
//!
//! This module provides integration with the upload-response service,
//! allowing RTMP streams to be processed through the shared-memory cache.

use access_unit::AccessUnit;
use bytes::{BufMut, Bytes, BytesMut};
use http_pack::stream::{StreamHeaders, StreamRequestHeaders};
use http_pack::{HeaderField, HttpVersion};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{debug, error, info};
use upload_response::UploadResponseService;

#[cfg(feature = "tls")]
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
#[cfg(feature = "tls")]
use std::io::BufReader;
#[cfg(feature = "tls")]
use tokio_rustls::TlsAcceptor;

/// Auth callback for RTMP connections
pub trait RtmpAuth: Send + Sync + 'static {
    fn authenticate(&self, app_name: &str, stream_key: &str) -> bool;
}

/// Default auth that allows all connections
pub struct AllowAll;

impl RtmpAuth for AllowAll {
    fn authenticate(&self, _app_name: &str, _stream_key: &str) -> bool {
        true
    }
}

/// Serialize an AccessUnit to bytes
/// Format: [stream_type:1][key:1][id:8][dts:8][pts:8][data_len:4][data:N]
pub fn serialize_access_unit(au: &AccessUnit) -> Bytes {
    let mut buf = BytesMut::with_capacity(30 + au.data.len());
    buf.put_u8(au.stream_type);
    buf.put_u8(if au.key { 1 } else { 0 });
    buf.put_u64(au.id);
    buf.put_u64(au.dts);
    buf.put_u64(au.pts);
    buf.put_u32(au.data.len() as u32);
    buf.extend_from_slice(&au.data);
    buf.freeze()
}

/// Deserialize an AccessUnit from bytes
pub fn deserialize_access_unit(data: &[u8]) -> Option<(AccessUnit, usize)> {
    if data.len() < 30 {
        return None;
    }
    let stream_type = data[0];
    let key = data[1] != 0;
    let id = u64::from_be_bytes(data[2..10].try_into().ok()?);
    let dts = u64::from_be_bytes(data[10..18].try_into().ok()?);
    let pts = u64::from_be_bytes(data[18..26].try_into().ok()?);
    let data_len = u32::from_be_bytes(data[26..30].try_into().ok()?) as usize;

    if data.len() < 30 + data_len {
        return None;
    }

    let au = AccessUnit {
        stream_type,
        key,
        id,
        dts,
        pts,
        data: Bytes::copy_from_slice(&data[30..30 + data_len]),
    };

    Some((au, 30 + data_len))
}

/// RTMP ingest server that feeds into UploadResponseService
pub struct RtmpUploadIngest<A: RtmpAuth = AllowAll> {
    service: Arc<UploadResponseService>,
    auth: Arc<A>,
}

impl RtmpUploadIngest<AllowAll> {
    pub fn new(service: Arc<UploadResponseService>) -> Self {
        Self {
            service,
            auth: Arc::new(AllowAll),
        }
    }
}

impl<A: RtmpAuth> RtmpUploadIngest<A> {
    pub fn with_auth(service: Arc<UploadResponseService>, auth: A) -> Self {
        Self {
            service,
            auth: Arc::new(auth),
        }
    }

    /// Start the RTMP listener on the given address (plain TCP)
    pub async fn start(
        self,
        addr: SocketAddr,
    ) -> Result<watch::Sender<()>, Box<dyn std::error::Error + Send + Sync>> {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let service = self.service;
        let auth = self.auth;

        let listener = TcpListener::bind(addr).await?;
        info!("RTMP upload-response server listening on {}", addr);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        info!("RTMP upload-response server shutting down");
                        break;
                    }
                    accept_result = listener.accept() => {
                        match accept_result {
                            Ok((stream, peer_addr)) => {
                                let _ = stream.set_nodelay(true);
                                let service = Arc::clone(&service);
                                let auth = Arc::clone(&auth);
                                tokio::spawn(async move {
                                    if let Err(e) = handle_connection(stream, peer_addr, service, auth).await {
                                        error!("RTMP connection error: {}", e);
                                    }
                                });
                            }
                            Err(e) => {
                                error!("RTMP accept error: {}", e);
                            }
                        }
                    }
                }
            }
        });

        Ok(shutdown_tx)
    }

    /// Start the RTMPS (TLS) listener on the given address
    #[cfg(feature = "tls")]
    pub async fn start_tls(
        self,
        addr: SocketAddr,
        cert_pem: &[u8],
        key_pem: &[u8],
    ) -> Result<watch::Sender<()>, Box<dyn std::error::Error + Send + Sync>> {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let service = self.service;
        let auth = self.auth;

        // Parse certs and key
        let certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(cert_pem))
                .filter_map(|r| r.ok())
                .collect();

        let key: PrivateKeyDer<'static> =
            rustls_pemfile::private_key(&mut BufReader::new(key_pem))?
                .ok_or("no private key found")?;

        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.kx_groups = vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
            rustls::crypto::aws_lc_rs::kx_group::SECP256R1MLKEM768,
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
            rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
            rustls::crypto::aws_lc_rs::kx_group::MLKEM1024,
        ];
        for (idx, target) in [
            rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
            rustls::crypto::aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
            rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
        ]
        .into_iter()
        .enumerate()
        {
            if let Some(pos) = provider.cipher_suites.iter().position(|s| *s == target) {
                let suite = provider.cipher_suites.remove(pos);
                provider.cipher_suites.insert(idx, suite);
            }
        }
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(certs, key)?;
        config.ignore_client_order = true;

        let acceptor = TlsAcceptor::from(Arc::new(config));

        let listener = TcpListener::bind(addr).await?;
        info!("RTMPS (TLS) upload-response server listening on {}", addr);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        info!("RTMPS upload-response server shutting down");
                        break;
                    }
                    accept_result = listener.accept() => {
                        match accept_result {
                            Ok((tcp_stream, peer_addr)) => {
                                let _ = tcp_stream.set_nodelay(true);
                                let service = Arc::clone(&service);
                                let auth = Arc::clone(&auth);
                                let acceptor = acceptor.clone();
                                tokio::spawn(async move {
                                    match acceptor.accept(tcp_stream).await {
                                        Ok(tls_stream) => {
                                            if let Err(e) = handle_connection(tls_stream, peer_addr, service, auth).await {
                                                error!("RTMPS connection error: {}", e);
                                            }
                                        }
                                        Err(e) => {
                                            error!("TLS handshake error: {}", e);
                                        }
                                    }
                                });
                            }
                            Err(e) => {
                                error!("RTMPS accept error: {}", e);
                            }
                        }
                    }
                }
            }
        });

        Ok(shutdown_tx)
    }
}

use crate::listener::{parse_rtmp_aac_config, AacAudioConfig};
use boxer::rtmp::{extract_aac_access_unit, extract_video_access_unit};
use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ServerSession, ServerSessionConfig, ServerSessionEvent, ServerSessionResult, StreamMetadata,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{timeout, Duration};

const READ_TIMEOUT_SECS: u64 = 30;

async fn handle_connection<S, A>(
    mut stream: S,
    peer_addr: SocketAddr,
    service: Arc<UploadResponseService>,
    auth: Arc<A>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncRead + AsyncWrite + Unpin,
    A: RtmpAuth,
{
    let upload_stream = service
        .open_stream()
        .await
        .map_err(|e| format!("Failed to open stream: {}", e))?;
    let stream_id = upload_stream.stream_id();
    let rx = service.register_response(stream_id).await;

    debug!(
        stream_id,
        peer = %peer_addr,
        "RTMP connection received"
    );

    // Perform RTMP handshake
    let mut handshake = Handshake::new(PeerType::Server);
    let server_p0_and_p1 = handshake.generate_outbound_p0_and_p1()?;
    stream.write_all(&server_p0_and_p1).await?;

    let mut buffer = [0u8; 4096];
    let remaining_bytes = loop {
        let bytes_read = stream.read(&mut buffer).await?;
        if bytes_read == 0 {
            return Ok(());
        }

        match handshake.process_bytes(&buffer[..bytes_read])? {
            HandshakeProcessResult::InProgress { response_bytes } => {
                stream.write_all(&response_bytes).await?;
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                stream.write_all(&response_bytes).await?;
                break remaining_bytes;
            }
        }
    };

    debug!(stream_id, "RTMP handshake complete");

    // Create RTMP session
    let config = ServerSessionConfig::new();
    let (mut session, mut results) = ServerSession::new(config)?;

    // Process any remaining bytes from handshake
    if !remaining_bytes.is_empty() {
        let more_results = session.handle_input(&remaining_bytes)?;
        results.extend(more_results);
    }

    let mut app_name = String::new();
    let mut publishing = false;
    let mut headers_written = false;
    let mut metadata: Option<StreamMetadata> = None;
    let mut sps_pps: Option<Bytes> = None;
    let mut aac_config: Option<AacAudioConfig> = None;
    let mut au_count = 0u64;

    let slot_bytes = service.config().slot_bytes();
    let mut pending = Vec::new();

    // Main loop
    loop {
        // Handle session results
        for result in results.drain(..) {
            match result {
                ServerSessionResult::OutboundResponse(packet) => {
                    stream.write_all(&packet.bytes).await?;
                }
                ServerSessionResult::RaisedEvent(event) => {
                    match event {
                        ServerSessionEvent::ConnectionRequested {
                            request_id,
                            app_name: app,
                        } => {
                            app_name = app;
                            let response_results = session.accept_request(request_id)?;
                            for r in response_results {
                                if let ServerSessionResult::OutboundResponse(packet) = r {
                                    stream.write_all(&packet.bytes).await?;
                                }
                            }
                        }
                        ServerSessionEvent::PublishStreamRequested {
                            request_id,
                            app_name: _,
                            stream_key: key,
                            mode: _,
                        } => {
                            let stream_key = key;

                            // Auth check
                            if !auth.authenticate(&app_name, &stream_key) {
                                error!(stream_id, "RTMP auth failed");
                                return Ok(());
                            }

                            // Write headers to cache
                            let headers = StreamHeaders::Request(StreamRequestHeaders {
                                stream_id,
                                version: HttpVersion::Http11,
                                method: b"POST".to_vec(),
                                scheme: None,
                                authority: None,
                                path: format!("/rtmp/{}/{}", app_name, stream_key).into_bytes(),
                                headers: vec![
                                    HeaderField {
                                        name: b"x-rtmp-app".to_vec(),
                                        value: app_name.clone().into_bytes(),
                                    },
                                    HeaderField {
                                        name: b"x-rtmp-stream-key".to_vec(),
                                        value: stream_key.clone().into_bytes(),
                                    },
                                    HeaderField {
                                        name: b"x-peer-addr".to_vec(),
                                        value: peer_addr.to_string().into_bytes(),
                                    },
                                ],
                            });

                            service
                                .write_request_headers(stream_id, headers)
                                .await
                                .map_err(|e| format!("Failed to write headers: {}", e))?;
                            headers_written = true;

                            let response_results = session.accept_request(request_id)?;
                            for r in response_results {
                                if let ServerSessionResult::OutboundResponse(packet) = r {
                                    stream.write_all(&packet.bytes).await?;
                                }
                            }
                            publishing = true;
                            debug!(
                                stream_id,
                                app = %app_name,
                                key = %stream_key,
                                "RTMP publishing started"
                            );
                        }
                        ServerSessionEvent::StreamMetadataChanged { metadata: meta, .. } => {
                            metadata = Some(meta);
                        }
                        ServerSessionEvent::VideoDataReceived {
                            data, timestamp, ..
                        } => {
                            if publishing && headers_written {
                                let video = extract_video_access_unit(
                                    data,
                                    timestamp.value as u64,
                                    sps_pps.as_ref(),
                                );

                                if let Some(mut video) = video {
                                    if video.is_sequence_header {
                                        sps_pps = Some(video.access_unit.data.clone());
                                    } else {
                                        video.access_unit.id = au_count;
                                        au_count += 1;

                                        let serialized = serialize_access_unit(&video.access_unit);
                                        pending.extend_from_slice(&serialized);
                                    }
                                }

                                // Write full slots - awaits are outside the match
                                while pending.len() >= slot_bytes {
                                    let chunk: Vec<u8> = pending.drain(..slot_bytes).collect();
                                    service
                                        .append_request_body(stream_id, Bytes::from(chunk))
                                        .await
                                        .map_err(|e| format!("Failed to write body: {}", e))?;
                                }
                            }
                        }
                        ServerSessionEvent::AudioDataReceived {
                            data, timestamp, ..
                        } => {
                            if publishing && headers_written {
                                if let Some(config) = parse_rtmp_aac_config(&data) {
                                    aac_config = Some(config);
                                    continue;
                                }

                                let config = aac_config.or_else(|| {
                                    let metadata = metadata.as_ref()?;
                                    Some(AacAudioConfig {
                                        channels: metadata.audio_channels? as u8,
                                        sample_rate: metadata.audio_sample_rate?,
                                    })
                                });
                                let Some(config) = config else {
                                    continue;
                                };
                                let Some(au) = extract_aac_access_unit(
                                    data,
                                    timestamp.value as u64,
                                    config.channels,
                                    config.sample_rate,
                                    au_count,
                                ) else {
                                    continue;
                                };
                                au_count += 1;

                                let serialized = serialize_access_unit(&au);
                                pending.extend_from_slice(&serialized);

                                // Write full slots
                                while pending.len() >= slot_bytes {
                                    let chunk: Vec<u8> = pending.drain(..slot_bytes).collect();
                                    service
                                        .append_request_body(stream_id, Bytes::from(chunk))
                                        .await
                                        .map_err(|e| format!("Failed to write body: {}", e))?;
                                }
                            }
                        }
                        ServerSessionEvent::PublishStreamFinished { .. } => {
                            debug!(stream_id, "RTMP publish finished");
                        }
                        _ => {}
                    }
                }
                ServerSessionResult::UnhandleableMessageReceived(_) => {}
            }
        }

        // Read more data
        match timeout(
            Duration::from_secs(READ_TIMEOUT_SECS),
            stream.read(&mut buffer),
        )
        .await
        {
            Ok(Ok(0)) => {
                debug!(stream_id, "RTMP connection closed by peer");
                break;
            }
            Ok(Ok(n)) => {
                results = session.handle_input(&buffer[..n])?;
            }
            Ok(Err(e)) => {
                error!(stream_id, error = %e, "RTMP read error");
                break;
            }
            Err(_) => {
                debug!(stream_id, "RTMP read timeout");
                break;
            }
        }
    }

    // Flush remaining data
    if !pending.is_empty() && headers_written {
        service
            .append_request_body(stream_id, Bytes::from(pending))
            .await
            .map_err(|e| format!("Failed to write final body: {}", e))?;
    }

    // End marker
    if headers_written {
        service
            .end_request(stream_id)
            .await
            .map_err(|e| format!("Failed to end request: {}", e))?;

        debug!(
            stream_id,
            au_count, "RTMP request complete, waiting for response"
        );

        let timeout_duration = Duration::from_millis(service.config().response_timeout_ms);

        match timeout(timeout_duration, rx).await {
            Ok(Ok(Ok(cached))) => {
                debug!(
                    stream_id,
                    status = ?cached.status,
                    len = cached.body.len(),
                    headers = cached.headers.len(),
                    "Got RTMP response"
                );
            }
            Ok(Ok(Err(e))) => {
                error!(stream_id, error = %e, "Response error");
                service.drop_response_channel(stream_id).await;
            }
            Ok(Err(_)) => {
                error!(stream_id, "Response channel closed");
                service.drop_response_channel(stream_id).await;
            }
            Err(_) => {
                error!(stream_id, "Response timeout");
                service.drop_response_channel(stream_id).await;
            }
        }
    }

    upload_stream.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{deserialize_access_unit, serialize_access_unit};
    use access_unit::AccessUnit;
    use bytes::Bytes;

    #[test]
    fn access_unit_round_trip_is_exact() {
        let expected = AccessUnit {
            stream_type: 0x1b,
            key: true,
            id: 42,
            dts: 90_000,
            pts: 93_600,
            data: Bytes::from_static(b"rtmp-access-unit"),
        };

        let encoded = serialize_access_unit(&expected);
        let (actual, consumed) = deserialize_access_unit(&encoded).expect("complete access unit");

        assert_eq!(consumed, encoded.len());
        assert_eq!(actual.stream_type, expected.stream_type);
        assert_eq!(actual.key, expected.key);
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.dts, expected.dts);
        assert_eq!(actual.pts, expected.pts);
        assert_eq!(actual.data, expected.data);
    }

    #[test]
    fn access_unit_decode_waits_for_complete_payload() {
        let access_unit = AccessUnit {
            stream_type: 0x0f,
            key: false,
            id: 7,
            dts: 1_024,
            pts: 1_024,
            data: Bytes::from_static(b"aac"),
        };
        let encoded = serialize_access_unit(&access_unit);

        assert!(deserialize_access_unit(&encoded[..encoded.len() - 1]).is_none());
    }
}
