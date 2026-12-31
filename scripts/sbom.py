"""Create an SPDX 2.3 module inventory from go list -m -json all."""
import datetime
import json
import sys
import uuid

text = sys.stdin.read()
decoder = json.JSONDecoder()
modules = []
while text.strip():
    text = text.lstrip()
    item, end = decoder.raw_decode(text)
    modules.append(item)
    text = text[end:]
packages = []
for i, module in enumerate(modules):
    packages.append({"SPDXID": f"SPDXRef-Package-{i}", "name": module["Path"],
        "versionInfo": module.get("Version", "workspace"), "downloadLocation": "NOASSERTION",
        "filesAnalyzed": False, "licenseConcluded": "NOASSERTION",
        "licenseDeclared": "NOASSERTION", "copyrightText": "NOASSERTION"})
doc = {"spdxVersion": "SPDX-2.3", "dataLicense": "CC0-1.0", "SPDXID": "SPDXRef-DOCUMENT",
    "name": "gateway-module-inventory", "documentNamespace": f"https://spdx.org/spdxdocs/gateway-{uuid.uuid4()}",
    "creationInfo": {"creators": ["Tool: gateway-sbom"], "created": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")},
    "packages": packages, "relationships": [{"spdxElementId": "SPDXRef-DOCUMENT",
    "relationshipType": "DESCRIBES", "relatedSpdxElement": "SPDXRef-Package-0"}] if packages else []}
for i in range(1, len(packages)):
    doc["relationships"].append({"spdxElementId": "SPDXRef-Package-0", "relationshipType": "DEPENDS_ON",
                                 "relatedSpdxElement": f"SPDXRef-Package-{i}"})
json.dump(doc, sys.stdout, indent=2)
