// import { Worker } from "bullmq";
// import IORedis from "ioredis";
// import axios from "axios";
// import FormData from "form-data";
// const connection = new IORedis({
//   maxRetriesPerRequest: null,
// });

// const worker = new Worker(
//   "msgQueue",
//   async (job) => {
//     console.log("Processing Job:", job.id);
//     console.log("Data:", job.data);
//     const formData = new FormData();
//     formData.append("data", JSON.stringify(job.data.body));
//     const attachments = job.data.attachments || [];
//     attachments.forEach((file) => {
//       formData.append("attachments", Buffer.from(file.buffer.data), {
//         filename: file.originalname,
//         contentType: file.mimetype,
//       });
//     });
//     try {
//       const response = await axios.post(
//         "http://localhost:8001/api/v1/sale/invoice/send/email",
//         formData,
//         {
//           headers: {
//             ...formData.getHeaders(),
//             Cookie: job.data.cookie,
//             companyid:job.data.companyid
//           },
//         },
//       );

//       console.log("Response:", response.data);
//     } catch (error) {
//       if (axios.isAxiosError(error)) {
//         console.log("Status:", error.response?.status);
//         // console.log("Response:", error.response?.data);
//         // console.log("Headers:", error.response?.headers);
//       } else {
//         console.log(error);
//       }

//       throw error; // BullMQ retry करेगा
//     }
//     // Actual work here
//     return "Done";
//   },
//   {
//     connection,
//   },
// );

// worker.on("completed", (job) => {
//   console.log(`Job ${job?.id} completed`);
// });

// worker.on("failed", (job, err) => {
//   console.log(`Job ${job?.id} failed:`, err.message);
// });


import { Sequelize } from "sequelize";
import axios from "axios";
import FormData from "form-data";
import { sequelize } from "./producer.js";

async function processJobs() {
    while (true) {
        const transaction = await sequelize.transaction();

        try {
            const [jobs] = await sequelize.query(
                `
                SELECT *
                FROM "public"."EmailQueue"
                WHERE "Status" = 'PENDING='
                ORDER BY "Priority" ASC, "CreatedAt" ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 1
                `,
                {
                    transaction,
                }
            );

            if (jobs.length === 0) {
                console.log("No jobs");
                await transaction.commit();

                await new Promise((resolve) =>
                    setTimeout(resolve, 3000)
                );

                continue;
            }

            const job = jobs[0];
            console.log(job);
            await sequelize.query(
                `
                UPDATE "EmailQueue"
                SET "Status" = 'PROCESSING'
                WHERE "Id" = :id
                `,
                {
                    replacements: {
                        id: job.Id,
                    },
                    transaction,
                }
            );

            await transaction.commit();

            console.log(`Processing Job ${job.Id}`);

            const payload = job.Payload;

            const formData = new FormData();

            formData.append(
                "data",
                JSON.stringify(payload.body)
            );

            (payload.attachments || []).forEach((file) => {
                formData.append(
                    "attachments",
                    Buffer.from(file.buffer.data),
                    {
                        filename: file.originalname,
                        contentType: file.mimetype,
                    }
                );
            });

            try {
                await axios.post(
                    "http://localhost:8001/api/v1/sale/invoice/send/email",
                    formData,
                    {
                        headers: {
                            ...formData.getHeaders(),
                            Cookie: payload.cookie,
                            companyid: payload.companyid,
                        },
                    }
                );

                await sequelize.query(
                    `
                    UPDATE "EmailQueue"
                    SET
                        "Status"='COMPLETED',
                        "ProcessedAt"=NOW()
                    WHERE "Id"=:id
                    `,
                    {
                        replacements: {
                            id: job.Id,
                        },
                    }
                );

                console.log(`Job ${job.Id} completed`);
            } catch (error) {
                await sequelize.query(
                    `
                    UPDATE "EmailQueue"
                    SET
                        "Status"='FAILED',
                        "Attempts"="Attempts"+1,
                        "Error"=:error
                    WHERE "Id"=:id
                    `,
                    {
                        replacements: {
                            id: job.Id,
                            error: error.message,
                        },
                    }
                );

                console.log(
                    `Job ${job.Id} failed`,
                    error.message
                );
            }
        } catch (error) {
            await transaction.rollback();

            console.log(error);

            await new Promise((resolve) =>
                setTimeout(resolve, 3000)
            );
        }
    }
}

processJobs();