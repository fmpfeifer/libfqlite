package fqlite.base;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TablesOfInterestTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Path createDb() throws Exception {
        return TestSupport.createDb(tmp.getRoot().toPath(), "two.db", c -> {
            TestSupport.exec(c, "PRAGMA secure_delete=OFF",
                    "CREATE TABLE message(id INTEGER PRIMARY KEY, chat INTEGER, body TEXT)",
                    "CREATE INDEX message_chat ON message(chat)",
                    "CREATE TABLE other(id INTEGER PRIMARY KEY, name TEXT, value INTEGER)");
            c.setAutoCommit(false);
            for (int i = 1; i <= 500; i++) {
                TestSupport.exec(c, "INSERT INTO message(chat, body) VALUES(" + (i % 7) + ", 'message body " + i + "')",
                        "INSERT INTO other(name, value) VALUES('other name " + i + "', " + i + ")");
            }
            c.commit();
            c.setAutoCommit(true);
            TestSupport.exec(c, "DELETE FROM message WHERE id % 3 = 0", "DELETE FROM other WHERE id % 3 = 0");
        });
    }

    private static Job process(Path db, boolean onlyDeleted, List<String> tables) throws Exception {
        Job job = new Job();
        job.setPath(db.toString());
        job.recoverOnlyDeletedRecords = onlyDeleted;
        job.collectInternalRows = false;
        job.setTablesOfInterest(tables);
        assertEquals(0, job.processDB());
        return job;
    }

    private static List<String> rows(Job job, String table) {
        return job.getRowsForTable(table).stream().map(Object::toString).sorted().collect(Collectors.toList());
    }

    @Test
    public void reportsOnlyTablesOfInterestWithSameRecords() throws Exception {
        Path db = createDb();
        for (boolean onlyDeleted : new boolean[] { false, true }) {
            Job all = process(db, onlyDeleted, null);
            Job filtered = process(db, onlyDeleted, Arrays.asList("MESSAGE"));

            assertTrue(!rows(all, "message").isEmpty());
            assertTrue(!rows(all, "other").isEmpty());
            assertTrue(TestSupport.countDeleted(all, "message") > 0);
            assertEquals(rows(all, "message"), rows(filtered, "message"));
            assertTrue(rows(filtered, "other").isEmpty());
            assertTrue(rows(filtered, "__UNASSIGNED").isEmpty());
            /* the schema of all tables is still read */
            assertTrue(filtered.headers.containsKey("other"));
        }
    }

    @Test
    public void emptyOrNullMeansAllTables() throws Exception {
        Path db = createDb();
        Job all = process(db, false, null);
        Job empty = process(db, false, Arrays.asList());
        assertEquals(rows(all, "message"), rows(empty, "message"));
        assertEquals(rows(all, "other"), rows(empty, "other"));
    }
}
