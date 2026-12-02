import datetime
import ipaddress
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from src.config import CERTS_DIR


def generate_tls_certificates(force: bool = False) -> tuple[Path, Path]:
    """Generate a local self-signed Root CA and a server certificate for MongoDB TLS."""
    CERTS_DIR.mkdir(parents=True, exist_ok=True)
    ca_cert_path = CERTS_DIR / "ca.pem"
    ca_key_path = CERTS_DIR / "ca.key"
    server_pem_path = CERTS_DIR / "server.pem"

    if not force and ca_cert_path.exists() and server_pem_path.exists():
        print(f"[TLS] Certyfikaty juz istnieja w {CERTS_DIR}. Pomijam generowanie (uzyj --force aby nadpisac).")
        return ca_cert_path, server_pem_path

    now = datetime.datetime.now(datetime.timezone.utc)

    # 1. Root CA key & certificate
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_subject = x509.Name([
        x509.NameAttribute(NameOID.COUNTRY_NAME, "PL"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "BigData Chess Analytics Local CA"),
        x509.NameAttribute(NameOID.COMMON_NAME, "BigData-Local-Root-CA"),
    ])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_subject)
        .issuer_name(ca_subject)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=365))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                key_encipherment=False,
                content_commitment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .sign(ca_key, hashes.SHA256())
    )

    ca_key_bytes = ca_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption(),
    )
    ca_cert_bytes = ca_cert.public_bytes(serialization.Encoding.PEM)
    ca_key_path.write_bytes(ca_key_bytes)
    ca_cert_path.write_bytes(ca_cert_bytes)

    # 2. MongoDB server key & certificate signed by Root CA
    server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    server_subject = x509.Name([
        x509.NameAttribute(NameOID.COUNTRY_NAME, "PL"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "BigData Chess Analytics"),
        x509.NameAttribute(NameOID.COMMON_NAME, "localhost"),
    ])
    san = x509.SubjectAlternativeName([
        x509.DNSName("localhost"),
        x509.DNSName("mongodb"),
        x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
    ])
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(server_subject)
        .issuer_name(ca_subject)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=365))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(san, critical=False)
        .add_extension(
            x509.ExtendedKeyUsage([
                x509.oid.ExtendedKeyUsageOID.SERVER_AUTH,
                x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH,
            ]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    server_key_bytes = server_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption(),
    )
    server_cert_bytes = server_cert.public_bytes(serialization.Encoding.PEM)

    # MongoDB expects server certificate + private key in a single PEM file
    server_pem_path.write_bytes(server_cert_bytes + server_key_bytes)

    print(f"[TLS] Wygenerowano certyfikaty CA i serwera MongoDB:")
    print(f"      CA:     {ca_cert_path}")
    print(f"      Server: {server_pem_path}")
    return ca_cert_path, server_pem_path


if __name__ == "__main__":
    generate_tls_certificates()
