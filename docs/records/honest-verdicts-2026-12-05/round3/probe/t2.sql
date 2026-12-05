create table orderPNL("ID" INT NOT NULL, "pnl" INT, "pName" VARCHAR(200), "linktoProduct" INT, PRIMARY KEY("ID"));
create table intermediate("joinId" INT NOT NULL, "attribute" INT, PRIMARY KEY("joinId"));
create table intermediateTwo("joinId" INT NOT NULL, "linkToProduct" INT, "type" VARCHAR(200), PRIMARY KEY("joinId"));
create table ProductTable ("id" Integer, "name" VARCHAR(200), "type" VARCHAR(200), "from_z" TIMESTAMP, "thru_z" TIMESTAMP);
insert into ProductTable values(1,'ProductName','STOCK','2015-8-15 00:00:00','2015-8-26 00:00:00');
insert into ProductTable values(2,'ProductName1','STOCK','2015-8-26 00:00:00','2015-10-16 00:00:00');
insert into ProductTable values(2,'ProductName2','STOCK','2015-10-16 00:00:00','9999-12-31 00:00:00');
insert into ProductTable values(3,'ProductName3','OPTION','2015-8-26 00:00:00','9999-12-31 00:00:00');
insert into orderPNL (ID, pnl, pName, linktoProduct) values (901, 10, 'p1', 3);
insert into orderPNL (ID, pnl, pName, linktoProduct) values (902, 20, 'p2', NULL);
insert into orderPNL (ID, pnl, pName, linktoProduct) values (903, 30, 'p3', NULL);
insert into intermediate (joinId, attribute) values (901, NULL);
insert into intermediate (joinId, attribute) values (903, NULL);
insert into intermediateTwo (joinId, linkToProduct, type) values (901, 3, 'OPTION');
insert into intermediateTwo (joinId, linkToProduct, type) values (903, 999, 'X');
select 'CST' as "CONSTRAINT_ID", 'Error' as "ENFORCEMENT_LEVEL", 'Constraint to ensure that $this.businessDate milestoning property is processed correctly when mapped to a View' as "MESSAGE", "root".ID as "ID" from orderPNL as "root" left outer join (select "intermediate_1".joinId as joinId, "producttableview_0".link as link from intermediate as "intermediate_1" inner join (select "root".joinId as j, "root".linkToProduct as l, "root".type as n, dateadd(DAY, -1, '2015-10-16') as "k_businessDate" from intermediateTwo as "root") as "intertwoview_0" on ("intermediate_1".joinId = "intertwoview_0".j) left outer join (select "root".name as name, "root".type as type, "root".ID as link, dateadd(DAY, -1, '2015-10-16') as "k_businessDate" from ProductTable as "root") as "producttableview_0" on ("intertwoview_0".l = "producttableview_0".link)) as "intermediate_0" on ("root".ID = "intermediate_0".joinId) left outer join (select "intermediate_3".joinId as joinId, "intertwoview_1".l as l from intermediate as "intermediate_3" inner join (select "root".joinId as j, "root".linkToProduct as l, "root".type as n, dateadd(DAY, -1, '2015-10-16') as "k_businessDate" from intermediateTwo as "root") as "intertwoview_1" on ("intermediate_3".joinId = "intertwoview_1".j)) as "intermediate_2" on ("root".ID = "intermediate_2".joinId) left outer join (select "root".name as name, "root".type as type, "root".ID as link, dateadd(DAY, -1, '2015-10-16') as "k_businessDate" from ProductTable as "root") as "producttableview_1" on ("intermediate_2".l = "producttableview_1".link) where not ("intermediate_0".link is not null and "producttableview_1".link > 0);
SELECT 'CST' AS CONSTRAINT_ID, 'Error' AS ENFORCEMENT_LEVEL, 'Constraint to ensure that $this.businessDate milestoning property is processed correctly when mapped to a View' AS MESSAGE, t0.ID AS ID
FROM orderPNL AS t0
LEFT OUTER JOIN intermediate AS t1 ON t0.ID = t1.joinId
LEFT OUTER JOIN (
  SELECT t2.joinId AS j, t4.link AS InterTwo_Product_link
  FROM intermediateTwo AS t2
  LEFT OUTER JOIN (
    SELECT t3.ID AS link
    FROM ProductTable AS t3
  ) AS t4 ON t2.linkToProduct = t4.link
) AS t5 ON t1.joinId = t5.j
WHERE NOT t5.InterTwo_Product_link > 0
;
