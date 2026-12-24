// HTTP API base URL of each cluster node (the server's -http address, served over
// HTTPS in production, e.g. through Caddy). The defaults match deploy/docker-compose.cluster.yml.
window.CLUSTER_NODES = window.CLUSTER_NODES || [
  "http://localhost:8081",
  "http://localhost:8082",
  "http://localhost:8083",
];

// A public copy of the site without a public cluster behind it: visitors have no
// cluster on their own localhost, so hide the links and send them to the playground.
if (!["localhost", "127.0.0.1", ""].includes(location.hostname) &&
    window.CLUSTER_NODES.every((u) => new URL(u).hostname === "localhost")) {
  document.documentElement.classList.add("no-cluster");
  if (/\/cluster(\.html)?$/.test(location.pathname)) location.replace("/#playground");
}
