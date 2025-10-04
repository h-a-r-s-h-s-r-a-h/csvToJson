const fs = require('fs');
const path = require('path');
const csv = require('csv-parser');

// MongoDB-style ObjectId generator
function generateObjectId() {
    const timestamp = Math.floor(new Date().getTime() / 1000).toString(16);
    const random = Math.random().toString(16).substring(2, 8);
    const counter = Math.floor(Math.random() * 16777216).toString(16).padStart(6, '0');
    return timestamp + random + counter;
}

// Convert CSV to MongoDB-style JSON using streaming
async function convertCsvToMongoJson(csvFilePath, outputFilePath) {
    return new Promise((resolve, reject) => {
        let recordCount = 0;
        let writeStream = fs.createWriteStream(outputFilePath);
        let isFirstRecord = true;

        writeStream.write('[\n');

        fs.createReadStream(csvFilePath)
            .pipe(csv())
            .on('data', (data) => {
                // Create MongoDB-style document
                const mongoDoc = {
                    _id: generateObjectId(),
                    ...data
                };

                // Convert all values to strings and handle null/empty values
                Object.keys(mongoDoc).forEach(key => {
                    if (key === '_id') return; // Keep ObjectId as string
                    
                    const value = mongoDoc[key];
                    if (value === null || value === undefined || value === '') {
                        mongoDoc[key] = null;
                    } else {
                        mongoDoc[key] = String(value);
                    }
                });

                // Write to stream
                if (!isFirstRecord) {
                    writeStream.write(',\n');
                }
                writeStream.write(JSON.stringify(mongoDoc, null, 2));
                isFirstRecord = false;
                recordCount++;
            })
            .on('end', () => {
                writeStream.write('\n]');
                writeStream.end();
                
                writeStream.on('finish', () => {
                    console.log(`Converted ${path.basename(csvFilePath)} -> ${path.basename(outputFilePath)} (${recordCount} records)`);
                    resolve(recordCount);
                });
            })
            .on('error', (error) => {
                console.error(`Error processing ${csvFilePath}:`, error);
                writeStream.end();
                reject(error);
            });
    });
}

// Main function to process all CSV files
async function processAllCsvFiles() {
    const inputDir = path.join(__dirname, 'outputFile');
    const outputDir = path.join(__dirname, 'mongodbData');
    
    // Create output directory if it doesn't exist
    if (!fs.existsSync(outputDir)) {
        fs.mkdirSync(outputDir, { recursive: true });
    }

    try {
        // Get all CSV files
        const files = fs.readdirSync(inputDir).filter(file => file.endsWith('.csv'));
        console.log(`Found ${files.length} CSV files to process`);

        let totalRecords = 0;

        // Process each CSV file
        for (let i = 0; i < files.length; i++) {
            const file = files[i];
            const csvPath = path.join(inputDir, file);
            const jsonFileName = file.replace('.csv', '.json');
            const jsonPath = path.join(outputDir, jsonFileName);
            
            console.log(`Processing ${file} (${i + 1}/${files.length})...`);
            
            try {
                const recordCount = await convertCsvToMongoJson(csvPath, jsonPath);
                totalRecords += recordCount;
                
            } catch (error) {
                console.error(`Failed to process ${file}:`, error.message);
            }
        }
        
        console.log(`\n=== Conversion Complete ===`);
        console.log(`Total files processed: ${files.length}`);
        console.log(`Total records converted: ${totalRecords}`);
        console.log(`Individual JSON files saved in: ${outputDir}`);

    } catch (error) {
        console.error('Error processing CSV files:', error);
    }
}

// Express server setup (optional - for API access)
const express = require('express');
const app = express();
const PORT = 3000;

app.use(express.json());

// API endpoint to get conversion status
app.get('/status', (req, res) => {
    const outputDir = path.join(__dirname, 'mongodbData');
    if (fs.existsSync(outputDir)) {
        const files = fs.readdirSync(outputDir);
        const jsonFiles = files.filter(file => file.endsWith('.json'));
        res.json({
            status: 'completed',
            totalFiles: jsonFiles.length,
            files: jsonFiles
        });
    } else {
        res.json({ status: 'not_started' });
    }
});

// API endpoint to get specific data
app.get('/data/:filename', (req, res) => {
    const filename = req.params.filename;
    const filePath = path.join(__dirname, 'mongodbData', filename);
    
    if (fs.existsSync(filePath)) {
        const data = JSON.parse(fs.readFileSync(filePath, 'utf8'));
        res.json(data);
    } else {
        res.status(404).json({ error: 'File not found' });
    }
});

// Start the conversion process immediately when server starts
console.log('Starting CSV to MongoDB JSON conversion...');
processAllCsvFiles().then(() => {
    console.log('Starting Express server...');
    app.listen(PORT, () => {
        console.log(`Server running on http://localhost:${PORT}`);
        console.log(`Visit http://localhost:${PORT}/status to check conversion status`);
    });
}).catch(error => {
    console.error('Conversion failed:', error);
    process.exit(1);
});
