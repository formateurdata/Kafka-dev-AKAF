output "public_ip" {
  description = "Adresse publique de la VM."
  value       = azurerm_public_ip.lab.ip_address
}

output "ssh_private_key_path" {
  description = "Cle privee SSH generee, a remettre au participant par un canal sur."
  value       = local_sensitive_file.ssh_private_key.filename
}

output "ssh_command" {
  description = "Connexion SSH a la VM."
  value       = "ssh -i ${local.private_key_path} ${var.admin_username}@${azurerm_public_ip.lab.ip_address}"
}

output "tunnel_command" {
  description = "Tunnel SSH vers les interfaces du lab. Laisser la commande ouverte. Les ports locaux sont prefixes par 1 pour ne pas se confondre avec ceux d'un lab local : JupyterLab 18888, Kafka UI 18080, Kibana 15601, Keycloak 18180, Grafana 13000, Prometheus 19090, Schema Registry 18081, Connect 18083, ksqlDB 18088, Elasticsearch 19200."
  value = join(" ", [
    "ssh -N -i ${local.private_key_path}",
    "-L 18888:127.0.0.1:8888",
    "-L 18080:127.0.0.1:8080",
    "-L 15601:127.0.0.1:5601",
    "-L 18180:127.0.0.1:8180",
    "-L 13000:127.0.0.1:3000",
    "-L 19090:127.0.0.1:9090",
    "-L 18081:127.0.0.1:8081",
    "-L 18083:127.0.0.1:8083",
    "-L 18088:127.0.0.1:8088",
    "-L 19200:127.0.0.1:9200",
    "${var.admin_username}@${azurerm_public_ip.lab.ip_address}",
  ])
}

output "jupyter_url" {
  description = "Adresse de JupyterLab a travers le tunnel du formateur, jeton compris quand jupyter_token est defini (sinon : jeton a lire sur la VM par lab/scripts/jupyter-url.sh). A donner aussi a VS Code (Existing Jupyter Server)."
  value       = var.jupyter_token == "" ? "http://localhost:18888/" : "http://localhost:18888/?token=${var.jupyter_token}"
}

output "bootstrap_check_command" {
  description = "Attend la fin de la preparation de la VM et affiche son resultat (attendu : OK)."
  value       = "ssh -i ${local.private_key_path} ${var.admin_username}@${azurerm_public_ip.lab.ip_address} 'cloud-init status --wait; cat /var/log/kafka-lab-bootstrap.status'"
}
