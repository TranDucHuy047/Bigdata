package com.huit.clickstream;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;

import static org.junit.Assert.*;

public class FeatureAndScoringTest {

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    @Test
    public void testExtractFeaturesMatchesSpec() {
        double[] f = FeatureSpec.extractFeatures(
                2_400_000.0, // cartValue
                2,           // itemCount
                3,           // nAdd
                1,           // nRemove
                5,           // nView
                2,           // nSearch
                4,           // nViewAfterAdd
                750.0,       // idleS (sẽ bị clip về 600.0)
                5000.0,      // sessionAgeS (sẽ bị clip về 3600.0)
                12.5,        // dwellAvgS
                6.0,         // localHour (sin=1.0, cos=0.0)
                "mobile",    // device
                1,           // isReturning
                "ads",       // referrer
                3,           // histOrders
                7            // histSessions
        );

        assertEquals(FeatureSpec.N_FEATURES, f.length);
        assertEquals(Math.log1p(2_400_000.0), f[0], 1e-6);
        assertEquals(2.0, f[1], 1e-6);
        assertEquals(1.0 / 3.0, f[6], 1e-6);       // remove_ratio = n_remove / max(1, n_add)
        assertEquals(600.0, f[8], 1e-6);           // idle_s clipped to 600
        assertEquals(3600.0, f[9], 1e-6);          // session_age_s clipped to 3600
        assertEquals(1.0, f[11], 1e-6);            // sin(2*pi*6/24) = 1
        assertEquals(0.0, f[12], 1e-6);            // cos(2*pi*6/24) = 0
        assertEquals(1.0, f[13], 1e-6);            // is_mobile
        assertEquals(1.0, f[15], 1e-6);            // ref_ads
        assertEquals(0.0, f[16], 1e-6);            // ref_email
        assertEquals(4.0 / 10.0, f[18], 1e-6);     // hist_conv_rate = (3+1)/(7+3)
        assertEquals(Math.log1p(7.0), f[19], 1e-6);
    }

    @Test
    public void testPredictProbabilityClipsOutOfBoundsAndAppliesCalibration() {
        ScoringBolt.LoadedModel m = new ScoringBolt.LoadedModel();
        m.featureNames = new String[]{"f0", "f1"};
        m.means = new double[]{0.0, 0.0};
        m.stds = new double[]{1.0, 1.0};
        m.featureMins = new double[]{-2.0, 0.0};
        m.featureMaxs = new double[]{2.0, 10.0};
        m.coef = new double[]{1.5, 0.5};
        m.intercept = -0.2;
        m.treeBlendWeight = 0.0; // Chỉ kiểm tra phần tuyến tính + calibration trước
        m.calibrationEnabled = true;
        m.calibrationScale = 0.8;
        m.calibrationShift = -0.5;

        // Đầu vào f0=100.0 vượt ngoài max=2.0 phải bị cắt về 2.0; f1=NaN phải dùng mean=0.0
        double pClipped = m.predictProbability(new double[]{100.0, Double.NaN});
        double pAtBound = m.predictProbability(new double[]{2.0, 0.0});
        assertEquals("Out-of-bounds value must be clipped identically to upper bound", pAtBound, pClipped, 1e-9);

        // Kiểm chứng kết quả Platt scaling thủ công
        double zLin = -0.2 + 1.5 * 2.0;
        double pRaw = ScoringBolt.LoadedModel.sigmoid(zLin);
        double expectedCal = ScoringBolt.LoadedModel.sigmoid(0.8 * ScoringBolt.LoadedModel.logit(pRaw) - 0.5);
        assertEquals(expectedCal, pClipped, 1e-9);
    }

    @Test
    public void testLoadModelDoesNotAdvanceTimestampOnCorruptJson() throws Exception {
        File modelFile = tmpFolder.newFile("scoring_model.json");
        String validJson = "{\n"
                + "  \"version\": \"v1-good\",\n"
                + "  \"feature_names\": [\"a\", \"b\"],\n"
                + "  \"means\": [0.0, 0.0],\n"
                + "  \"stds\": [1.0, 1.0],\n"
                + "  \"coef\": [0.5, -0.5],\n"
                + "  \"intercept\": 0.1,\n"
                + "  \"trees\": []\n"
                + "}";
        Files.write(modelFile.toPath(), validJson.getBytes(StandardCharsets.UTF_8));
        long tsGood1 = 1_700_000_000_000L;
        assertTrue(modelFile.setLastModified(tsGood1));

        ScoringBolt bolt = new ScoringBolt();
        bolt.setTestDependencies(null, null, modelFile.getAbsolutePath());
        ScoringBolt.LoadedModel first = bolt.loadModel(modelFile.getAbsolutePath());
        assertNotNull(first);
        assertEquals("v1-good", first.version);
        long savedTs = bolt.getLastFileModified();
        assertTrue(savedTs > 0);

        // Ghi đè file JSON lỗi (chưa ghi xong) với timestamp mới hơn
        Files.write(modelFile.toPath(), "{\"version\": \"broken\", \"coef\": [1.0".getBytes(StandardCharsets.UTF_8));
        assertTrue(modelFile.setLastModified(savedTs + 5000L));

        ScoringBolt.LoadedModel failed = bolt.loadModel(modelFile.getAbsolutePath());
        assertNull("Corrupt JSON must return null", failed);
        assertEquals("lastFileModified MUST NOT advance when JSON parsing fails", savedTs, bolt.getLastFileModified());

        // Sửa lại JSON hợp lệ cùng timestamp (savedTs + 5000L) -> checkHotReloadIfNeeded vẫn phải nạp được!
        String validJsonV2 = validJson.replace("v1-good", "v2-recovered");
        Files.write(modelFile.toPath(), validJsonV2.getBytes(StandardCharsets.UTF_8));
        assertTrue(modelFile.setLastModified(savedTs + 5000L));

        assertTrue("Hot-reload must recover once valid JSON is written", bolt.checkHotReloadIfNeeded(true));
        assertEquals("v2-recovered", bolt.getCurrentModel().version);
    }
}
