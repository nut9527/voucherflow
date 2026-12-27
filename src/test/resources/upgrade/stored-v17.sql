-- 仅在新建且已迁移至 V17 的演练库执行。账号由测试创建，编号 1 为管理员，2 至 4 为顾客。
INSERT INTO stores(id,name) VALUES(1,'upgrade-store');
INSERT INTO campaigns(id,name,total_stock,status,start_at,end_at,redeem_end_at,fulfillment_mode,created_by,
                      supplier_id,product_code,contract_version)
VALUES(1,'legacy-unbound',1,'ACTIVE',UTC_TIMESTAMP()-INTERVAL 1 DAY,UTC_TIMESTAMP()+INTERVAL 1 DAY,
       UTC_TIMESTAMP()+INTERVAL 2 DAY,'LOCAL',1,NULL,NULL,NULL),
      (2,'supplier-pending',1,'ACTIVE',UTC_TIMESTAMP()-INTERVAL 1 DAY,UTC_TIMESTAMP()+INTERVAL 1 DAY,
       UTC_TIMESTAMP()+INTERVAL 2 DAY,'SUPPLIER',1,'simulator','coffee','v1');
INSERT INTO campaigns(id,name,total_stock,status,start_at,end_at,redeem_end_at,fulfillment_mode,created_by,
                      store_id,redeemable_item,usage_rules,claim_mode,local_ledger_version,claim_engine_version,claim_dispatch)
VALUES(3,'previous-broker',1,'ACTIVE',UTC_TIMESTAMP()-INTERVAL 1 DAY,UTC_TIMESTAMP()+INTERVAL 1 DAY,
       UTC_TIMESTAMP()+INTERVAL 2 DAY,'LOCAL',1,1,'tea','in store','QUEUED',2,1,'BROKER'),
      (4,'previous-inbox',1,'ACTIVE',UTC_TIMESTAMP()-INTERVAL 1 DAY,UTC_TIMESTAMP()+INTERVAL 1 DAY,
       UTC_TIMESTAMP()+INTERVAL 2 DAY,'LOCAL',1,1,'tea','in store','QUEUED',2,2,'SQL_INBOX');
INSERT INTO campaign_stock_buckets(campaign_id,bucket_no,capacity,available_stock,reserved_stock,issued_stock)
VALUES(1,0,1,0,0,1),(2,0,1,0,1,0),(3,0,1,1,0,0),(4,0,1,1,0,0);
INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,status,expires_at,completed_at)
VALUES(1,UUID(),1,2,'LOCAL','FULFILLED',UTC_TIMESTAMP()+INTERVAL 2 DAY,UTC_TIMESTAMP());
INSERT INTO user_vouchers(id,order_id,campaign_id,user_id,status,expires_at)
SELECT 1,id,campaign_id,user_id,'UNUSED',expires_at FROM fulfillment_orders WHERE id=1;
INSERT INTO notifications(user_id,order_id,voucher_id,content) VALUES(2,1,1,'legacy');
INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,status,expires_at,
    supplier_id,product_code,contract_version,request_fingerprint,idempotency_deadline_at,subject_ref,
    job_state,next_action,attempt_count,issue_attempts)
VALUES(2,UUID(),2,2,'SUPPLIER','UNKNOWN',UTC_TIMESTAMP()+INTERVAL 2 DAY,
       'simulator','coffee','v1',REPEAT('a',64),UTC_TIMESTAMP()+INTERVAL 1 DAY,'user:2','READY','QUERY',1,1);
INSERT INTO fulfillment_attempts(id,order_id,execution_token,action,outcome,finished_at)
VALUES(UUID(),2,UUID(),'ISSUE','UNKNOWN',UTC_TIMESTAMP());
INSERT INTO stock_ledger(order_id,campaign_id,entry_type,delta_available,delta_reserved,delta_issued)
VALUES(1,1,'RESERVE',-1,1,0),(1,1,'CONFIRM',0,-1,1),(2,2,'RESERVE',-1,1,0);

-- 4 号活动最后一个已补货的库存单元和一条已占位置的在途申请。
INSERT INTO stock_unit_quotas(campaign_id,bucket_no,remaining_quota,next_unit_no) VALUES(4,0,0,2);
INSERT INTO stock_unit_replenishments(campaign_id,bucket_no,batch_id,first_unit_no,unit_count) VALUES(4,0,UUID(),1,1);
INSERT INTO stock_units(campaign_id,bucket_no,unit_no) VALUES(4,0,1);
INSERT INTO claim_inbox_slots(campaign_id,slot_id,occupied) VALUES(4,1,TRUE),(4,2,FALSE);
