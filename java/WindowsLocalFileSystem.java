import java.io.IOException;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.permission.FsPermission;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;

/** Local benchmark adapter for Windows hosts without Hadoop's POSIX chmod helper.
 * Windows ACLs remain controlled by the operating system. Never use on a cluster.
 */
public class WindowsLocalFileSystem extends LocalFileSystem {
    public static boolean useOnWindows() {
        if (!System.getProperty("os.name").startsWith("Windows")) return false;
        return true;
    }
    public WindowsLocalFileSystem() { super(); this.fs = new Raw(); }
    public static class Raw extends RawLocalFileSystem {
        @Override public FileStatus getFileStatus(Path path) throws IOException {
            java.nio.file.Path p=pathToFile(path).toPath();
            if (!Files.exists(p)) throw new java.io.FileNotFoundException(path.toString());
            BasicFileAttributes a=Files.readAttributes(p,BasicFileAttributes.class);
            return new FileStatus(a.size(),a.isDirectory(),1,getDefaultBlockSize(path),a.lastModifiedTime().toMillis(),
                a.lastAccessTime().toMillis(),FsPermission.getFileDefault(),System.getProperty("user.name"),"",makeQualified(path));
        }
        @Override public FileStatus[] listStatus(Path path) throws IOException {
            java.nio.file.Path p=pathToFile(path).toPath();
            if (!Files.isDirectory(p)) return new FileStatus[]{getFileStatus(path)};
            ArrayList<FileStatus> list=new ArrayList<>();
            try (java.nio.file.DirectoryStream<java.nio.file.Path> stream=Files.newDirectoryStream(p)) {
                for (java.nio.file.Path child: stream) list.add(getFileStatus(new Path(path,child.getFileName().toString())));
            }
            return list.toArray(new FileStatus[0]);
        }
        @Override public void setPermission(Path path, FsPermission permission) throws IOException {
            // Windows local ACLs are managed by the host.
        }
    }
}
