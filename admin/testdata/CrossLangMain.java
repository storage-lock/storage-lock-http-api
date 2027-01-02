import lock.storage.AdminClient;
import lock.storage.LockClient;
import lock.storage.LockClient.AcquireResult;
import lock.storage.LockClient.LockBusyException;
import lock.storage.LockClient.LockNotFoundException;
import lock.storage.LockView;

/**
 * 跨语言集成测试的 Java 入口：由 Go 测试（cross_language_test.go）编译并执行，
 * 对着同一份 Go HTTP 锁服务验证与 Python 客户端一致的语义。
 *
 * <p>除了 acquire/conflict/renew/release 的主路径，这里还固定住三件容易在
 * 各语言实现之间分叉的事：错误码分类、视图字段名、fencing token 的单调性。
 */
public class CrossLangMain {
    public static void main(String[] args) throws Exception {
        String base = args[0];

        LockClient a = new LockClient(base + "/tenant-a");
        LockClient b = new LockClient(base + "/tenant-b");

        AcquireResult r = a.acquire("order-1", "java-a", "5s");
        if (!"java-a".equals(r.ownerId) || r.fencingToken <= 0) {
            throw new AssertionError("JAVA-FAIL: acquire -> " + r);
        }
        try {
            a.acquire("order-1", "java-b", "5s");
            throw new AssertionError("JAVA-FAIL: second acquire should conflict");
        } catch (LockBusyException expected) { /* 409 正确 */ }
        a.renew("order-1", "java-a");
        String info = a.inspect("order-1");
        if (!info.contains("java-a")) {
            throw new AssertionError("JAVA-FAIL: inspect -> " + info);
        }
        a.release("order-1", "java-a");
        AcquireResult r2 = a.acquire("order-1", "java-b", "5s");
        if (!"java-b".equals(r2.ownerId)) {
            throw new AssertionError("JAVA-FAIL: acquire after release -> " + r2);
        }
        // fencing token 每次成功获取都必须单调递增：这是它的全部价值，
        // 取到相等或更小的值意味着下游的乐观并发控制会失效。
        if (r2.fencingToken <= r.fencingToken) {
            throw new AssertionError("JAVA-FAIL: fencing token must increase: " + r.fencingToken + " -> " + r2.fencingToken);
        }

        // 结构化视图：字段名必须与 Go 服务端 / storage-lock-cli 一致。
        LockView view = a.inspectView("order-1");
        if (!"held".equals(view.status) || !view.held) {
            throw new AssertionError("JAVA-FAIL: view status -> " + view);
        }
        if (!"java-b".equals(view.ownerId)) {
            throw new AssertionError("JAVA-FAIL: view owner -> " + view);
        }
        if (view.remainingLease.isEmpty()) {
            throw new AssertionError("JAVA-FAIL: held view must carry remaining_lease -> " + view);
        }
        if (view.version <= 0) {
            throw new AssertionError("JAVA-FAIL: view version must be positive -> " + view);
        }
        a.release("order-1", "java-b");

        // 释放后还是同一条记录（墓碑），status 必须变成 free 而不是消失。
        LockView tombstone = a.inspectView("order-1");
        if (!"free".equals(tombstone.status) || tombstone.held) {
            throw new AssertionError("JAVA-FAIL: tombstone status -> " + tombstone);
        }

        // 不存在的锁必须是 404 → LockNotFoundException，不能当成普通 IOException。
        try {
            a.inspectView("never-created-" + System.nanoTime());
            throw new AssertionError("JAVA-FAIL: inspect of unknown lock should 404");
        } catch (LockNotFoundException expected) { /* 404 正确 */ }

        // 管理客户端返回结构化对象，字段与 lockView 同名。
        AdminClient admin = new AdminClient(base + "/tenant-a");
        boolean found = false;
        for (LockView lock : admin.listLocks()) {
            if ("tenant-a/order-1".equals(lock.lockId) || "order-1".equals(lock.lockId)) {
                found = true;
                if (!"free".equals(lock.status)) {
                    throw new AssertionError("JAVA-FAIL: admin list status -> " + lock);
                }
            }
        }
        if (!found) {
            throw new AssertionError("JAVA-FAIL: admin list should contain order-1");
        }

        // 同一份存储上的租户隔离：不同前缀互不冲突，同前缀互斥。
        a.acquire("shared", "java-a", "5s");
        b.acquire("shared", "java-b", "5s");
        try {
            a.acquire("shared", "java-a2", "5s");
            throw new AssertionError("JAVA-FAIL: same-tenant second acquire should conflict");
        } catch (LockBusyException expected) { /* 409 正确 */ }
        b.release("shared", "java-b");
        a.release("shared", "java-a");

        System.out.println("JAVA-OK");
    }
}
