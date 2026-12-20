import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;
import javassist.ClassPool;
import javassist.CtClass;
import java.io.ByteArrayInputStream;

/** Limits the Windows compatibility adapter to this local benchmark JVM.
 * Hadoop FileUtil otherwise calls native access checks even for basic file I/O.
 */
public class WindowsCompatibilityAgent {
    public static void premain(String args, Instrumentation inst) {
        inst.addTransformer(new ClassFileTransformer() {
            public byte[] transform(ClassLoader loader, String name, Class<?> cls, ProtectionDomain domain, byte[] bytes) {
                if (!"org/apache/hadoop/fs/FileUtil".equals(name)) return null;
                try {
                    ClassPool pool=new ClassPool(true);
                    CtClass c=pool.makeClass(new ByteArrayInputStream(bytes));
                    for (String method: new String[]{"canRead","canWrite","canExecute"})
                        c.getDeclaredMethod(method).setBody("{ return $1."+method+"(); }");
                    byte[] result=c.toBytecode(); c.detach(); return result;
                } catch (Exception e) { throw new IllegalStateException(e); }
            }
        });
    }
}
