#!/usr/bin/env bash
set -euo pipefail

review_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
review_root="$(cd "$review_dir/../../.." && pwd)"
review_java="${JAVA_HOME:+$JAVA_HOME/bin/}java"
review_javac="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
review_gradle_cache="${GRADLE_USER_HOME:-$HOME/.gradle}/caches/modules-2/files-2.1"

command -v node >/dev/null
command -v rg >/dev/null
command -v timeout >/dev/null
if ! "$review_java" -version 2>&1 | head -1 | rg -q 'version "25([."]|$)'; then
    echo 'Java 25 gerekli. JAVA_HOME değişkenini Java 25 JDK dizinine ayarlayın.' >&2
    exit 1
fi

for review_module in can-cache-application can-cache-agent; do
    if [[ ! -d "$review_root/$review_module/build/classes/java/main" ||
          ! -d "$review_root/$review_module/build/quarkus-app/lib/main" ]]; then
        echo "Önce depo kökünde ./gradlew build çalıştırın: $review_module çıktısı eksik." >&2
        exit 1
    fi
done

# SmallRye Config, Quarkus dışında mapping üretirken ASM ister. İndirme yapılmaz.
review_asm="$(rg --files "$review_gradle_cache/org.ow2.asm/asm" 2>/dev/null | rg '/asm-[^/]+\.jar$' | sort -V | tail -1 || true)"
if [[ -z "$review_asm" ]]; then
    echo 'Gradle önbelleğinde ASM jar bulunamadı; önce ./gradlew build çalıştırın.' >&2
    exit 1
fi

review_work="$(mktemp -d "${TMPDIR:-/tmp}/can-cache-review.XXXXXX")"
trap 'rm -rf -- "$review_work"' EXIT
mkdir -p "$review_work/app" "$review_work/agent"
review_app_cp="$review_root/can-cache-application/build/classes/java/main:$review_root/can-cache-application/build/quarkus-app/lib/main/*:$review_root/can-cache-application/build/quarkus-app/lib/boot/*:$review_asm"
review_agent_cp="$review_root/can-cache-agent/build/classes/java/main:$review_root/can-cache-agent/build/quarkus-app/lib/main/*:$review_root/can-cache-agent/build/quarkus-app/lib/boot/*:$review_asm"

"$review_javac" -cp "$review_app_cp" -d "$review_work/app" \
    "$review_dir/ReviewRepro.java" "$review_dir/CoreRepro.java" \
    "$review_dir/CoreDeadlockRepro.java" "$review_dir/ClusterReviewRepro.java" \
    "$review_dir/MemberRemovalRepro.java" "$review_dir/LegacyCasRepro.java" \
    "$review_dir/PoolWaitRepro.java" "$review_dir/BootstrapEndpointRaceRepro.java" \
    "$review_dir/StrictQuorumRepro.java"
for review_class in com.cancache.agent.net.ReviewRepro CoreRepro CoreDeadlockRepro \
    ClusterReviewRepro MemberRemovalRepro LegacyCasRepro PoolWaitRepro BootstrapEndpointRaceRepro StrictQuorumRepro; do
    printf '\n%s\n' "$review_class"
    timeout 30 "$review_java" --enable-native-access=ALL-UNNAMED -Xmx128m \
        -cp "$review_work/app:$review_app_cp" "$review_class"
done

# Agent testindeki package-private erişimler için aynı modülün güncel kaynakları.
"$review_javac" -cp "$review_agent_cp" -d "$review_work/agent" \
    "$review_dir/LeaseRepro.java" \
    "$review_root/can-cache-agent/src/main/java/com/cancache/agent/service/UpstreamRegistry.java" \
    "$review_root/can-cache-agent/src/main/java/com/cancache/agent/service/RegistrationService.java" \
    "$review_root/can-cache-agent/src/main/java/com/cancache/agent/config/AgentConfigValidator.java"
printf '\nLeaseRepro\n'
timeout 30 "$review_java" --enable-native-access=ALL-UNNAMED -Xmx128m \
    -cp "$review_work/agent:$review_agent_cp" com.cancache.agent.service.LeaseRepro
printf '\noverview-gap.mjs\n'
node "$review_dir/overview-gap.mjs"
