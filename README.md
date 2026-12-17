# Online Boutique with two sharded services

This repository contains the two services we modified in [Online Boutique v0.10.7](https://github.com/GoogleCloudPlatform/microservices-demo/tree/5b608cb1dfe317d05e4f1bb8c99b7618452fde87) to study replica placement with [Diktyo M1 and M2](https://github.com/certainly-cyber/scheduler-plugins/blob/networkoverhead-m1-m2/README-networkoverhead.md#online-boutique-on-a-real-kubernetes-cluster). Each service directory is a complete Docker build context. The other nine application Pods use their original images.

## What changes on the request path

The homepage needs a list of products and a list of supported currencies. In the original services, a single replica can answer either list request independently. With `BOUTIQUE_SHARDS=2`, each service splits its static data into two parts. Whichever replica receives the list request reads the missing part from its peer over HTTP on port 9099, combines the parts in their original order and returns the usual gRPC response.

```text
GET /  →  frontend
           ├─ ListProducts            → catalog A (5)   ↔ catalog B (4)
           └─ GetSupportedCurrencies  → currency A (17) ↔ currency B (16)
```

Either replica can receive a call. Both derive the shard assignment from the sorted Pod IPv4 addresses. A product lookup can complete locally for an item in the local shard. A conversion can complete locally when both rates are present. List calls always need the peer. The services report unavailable when a required shard cannot be retrieved. With the variable unset or set to `1`, they use the original standalone path.

## Enable peer reads in Kubernetes

### Build and push the two images

Run these commands from the root of this repository for Linux/amd64 nodes. Replace `registry.example.com/team` throughout with a registry path you can push to and your cluster can pull from.

```sh
docker build --platform linux/amd64 -t registry.example.com/team/productcatalogservice:sharded-v1 ./src/productcatalogservice
docker build --platform linux/amd64 -t registry.example.com/team/currencyservice:sharded-v1 ./src/currencyservice
docker push registry.example.com/team/productcatalogservice:sharded-v1
docker push registry.example.com/team/currencyservice:sharded-v1
```

Each directory already contains the modified source and its own Dockerfile ([catalog](src/productcatalogservice/Dockerfile), [currency](src/currencyservice/Dockerfile)). No files need to be copied into the upstream source tree.

### Replace the images in `release/kubernetes-manifests.yaml`

Save a local copy of the [official Online Boutique v0.10.7 manifest](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/release/kubernetes-manifests.yaml). In each Deployment below, find the container named `server` under `spec.template.spec.containers` and replace its existing `image:` line with the matching image you pushed. Keep the indentation, the original gRPC Services and all other images unchanged.

| Deployment | Replacement line (links to the original) | New headless Service (`PEER_SERVICE`) |
| --- | --- | --- |
| [`productcatalogservice`](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/release/kubernetes-manifests.yaml#L400-L451) | [`image: registry.example.com/team/productcatalogservice:sharded-v1`](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/release/kubernetes-manifests.yaml#L431) | `productcatalogservice-peers` |
| [`currencyservice`](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/release/kubernetes-manifests.yaml#L251-L303) | [`image: registry.example.com/team/currencyservice:sharded-v1`](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/release/kubernetes-manifests.yaml#L282) | `currencyservice-peers` |

### Configure peer reads in the same manifest

The new images run in standalone mode by default. To enable peer reads, make these changes for both services before deploying the manifest.

1. **Set the replica count.** Set `spec.replicas` to `2` and `spec.strategy.type` to `Recreate` to avoid a third replica during updates.
2. **Add one headless Service per row** in the same namespace as its Deployment. Set `spec.selector.app` to the Deployment name, `spec.clusterIP` to `None` and `spec.publishNotReadyAddresses` to `true`. This lets both Pods discover each other before either is ready. Use TCP port `9099` for both `port` and `targetPort`.
3. **Append these entries to the existing `server` container's `env` list.** The example shows the catalog. For currency, change only `PEER_SERVICE` to `currencyservice-peers`.

   ```yaml
   - name: BOUTIQUE_SHARDS
     value: "2"
   - name: POD_IP
     valueFrom:
       fieldRef:
         fieldPath: status.podIP
   - name: PEER_SERVICE
     value: productcatalogservice-peers
   - name: PEER_PORT
     value: "9099"  # Default
   ```

4. **Check peer readiness.** In each container, add `{name: peer, containerPort: 9099}` to `ports` and replace `readinessProbe.grpc` with `httpGet: {path: /readyz, port: 9099}` under `readinessProbe`. Keep the gRPC liveness probe. Allow direct TCP traffic between the two Pod IPv4 addresses on port `9099` without rewriting the source IP.
