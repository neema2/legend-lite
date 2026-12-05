create schema base_view; create schema user_view_multi_agg; create schema user_view_agg;
Create Table base_view.Calendar("dt_date" DATE NULL, "fiscal_year" INTEGER NULL, "fiscal_month" INTEGER NULL, "fiscal_qtr" INTEGER NULL, "oid" BIGINT NOT NULL, "region" VARCHAR(32) NULL);
Create Table base_view.Product("prod_id" BIGINT NOT NULL, "prod_name" VARCHAR(200) NULL, "prod_line_id" BIGINT NULL);
Create Table base_view.ProductLine("prod_line_id" BIGINT NOT NULL, "prod_line_name" VARCHAR(200) NULL);
Create Table base_view.ProductDescription("from_z" TIMESTAMP NOT NULL, "thru_z" TIMESTAMP NULL, "prod_id" BIGINT NOT NULL, "prod_description" VARCHAR(200) NULL);
Create Table base_view.Employee("emp_id" BIGINT NOT NULL, "first_name" VARCHAR(200), "last_name" VARCHAR(200));
Create Table base_view.SalesTable("id" INTEGER, "sales_date" DATE, "is_cancelled_flag" VARCHAR(1), "product_id" BIGINT, "revenue" BIGINT, "discount" BIGINT, "emp_id" BIGINT);
Create Table user_view_agg.SalesTable_Day("id" INTEGER, "first_date" DATE, "is_cancelled_flag" VARCHAR(1), "product_id" BIGINT, "discount" BIGINT, "revenue" BIGINT);
Create Table user_view_agg.SalesTable_Month("id" INTEGER, "first_date" DATE, "is_cancelled_flag" VARCHAR(1), "product_id" BIGINT, "discount" BIGINT, "revenue" BIGINT);
Create Table user_view_multi_agg.SalesTable_Product_Month("sales_date" DATE, "product_id" BIGINT, "discount" BIGINT, "revenue" BIGINT);
Create Table user_view_multi_agg.SalesTable_ProdLine_Year("sales_date" DATE, "prod_line_id" BIGINT, "discount" BIGINT, "revenue" BIGINT);
Create Table user_view_multi_agg.SalesTable_ProdLine_SalesPerson_Year("sales_date" DATE, "prod_line_id" BIGINT, "emp_id" BIGINT, "discount" BIGINT, "revenue" BIGINT);
insert into base_view.Calendar (oid, dt_date, fiscal_year, fiscal_month, fiscal_qtr) values (900, '2017-03-01', 2017, 3, 1);
insert into base_view.Calendar (oid, dt_date, fiscal_year, fiscal_month, fiscal_qtr) values (901, '2016-03-01', 2016, 3, 1);
insert into base_view.ProductLine (prod_line_id, prod_line_name) values (801, 'Hardware');
insert into base_view.ProductLine (prod_line_id, prod_line_name) values (802, 'Software');
insert into base_view.ProductLine (prod_line_id, prod_line_name) values (803, 'Services');
insert into base_view.Product (prod_id, prod_name, prod_line_id) values (901, 'Widget', 801);
insert into base_view.Product (prod_id, prod_name, prod_line_id) values (902, 'Gadget', 802);
insert into base_view.Product (prod_id, prod_name, prod_line_id) values (2238011724, 'Special', 803);
insert into base_view.Employee (emp_id, first_name, last_name) values (701, 'Ann', 'Lee');
insert into base_view.Employee (emp_id, first_name, last_name) values (702, 'Bob', 'Kim');
insert into base_view.SalesTable (id, sales_date, is_cancelled_flag, product_id, revenue, discount, emp_id) values (901, '2017-03-01', 'N', 901, 100, 5, 701);
insert into base_view.SalesTable (id, sales_date, is_cancelled_flag, product_id, revenue, discount, emp_id) values (902, '2017-03-01', 'N', 901, 50, 5, 701);
insert into base_view.SalesTable (id, sales_date, is_cancelled_flag, product_id, revenue, discount, emp_id) values (903, '2016-03-01', 'Y', 902, 70, 0, 702);
insert into base_view.SalesTable (id, sales_date, is_cancelled_flag, product_id, revenue, discount, emp_id) values (904, '2017-03-01', 'N', 2238011724, 40, 0, 701);
insert into user_view_agg.SalesTable_Day (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (901, '2017-03-01', 'N', 901, 5, 150);
insert into user_view_agg.SalesTable_Day (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (902, '2016-03-01', 'Y', 902, 0, 70);
insert into user_view_agg.SalesTable_Day (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (903, '2017-03-01', 'N', 2238011724, 0, 40);
insert into user_view_agg.SalesTable_Month (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (901, '2017-03-01', 'N', 901, 5, 150);
insert into user_view_agg.SalesTable_Month (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (902, '2016-03-01', 'Y', 902, 0, 70);
insert into user_view_agg.SalesTable_Month (id, first_date, is_cancelled_flag, product_id, discount, revenue) values (903, '2017-03-01', 'N', 2238011724, 0, 40);
insert into user_view_multi_agg.SalesTable_Product_Month (sales_date, product_id, discount, revenue) values ('2017-03-01', 901, 5, 150);
insert into user_view_multi_agg.SalesTable_Product_Month (sales_date, product_id, discount, revenue) values ('2016-03-01', 902, 0, 70);
insert into user_view_multi_agg.SalesTable_Product_Month (sales_date, product_id, discount, revenue) values ('2017-03-01', 2238011724, 0, 40);
insert into user_view_multi_agg.SalesTable_ProdLine_Year (sales_date, prod_line_id, discount, revenue) values ('2017-03-01', 801, 5, 150);
insert into user_view_multi_agg.SalesTable_ProdLine_Year (sales_date, prod_line_id, discount, revenue) values ('2016-03-01', 802, 0, 70);
insert into user_view_multi_agg.SalesTable_ProdLine_Year (sales_date, prod_line_id, discount, revenue) values ('2017-03-01', 803, 0, 40);
insert into user_view_multi_agg.SalesTable_ProdLine_SalesPerson_Year (sales_date, prod_line_id, emp_id, discount, revenue) values ('2017-03-01', 801, 701, 5, 150);
insert into user_view_multi_agg.SalesTable_ProdLine_SalesPerson_Year (sales_date, prod_line_id, emp_id, discount, revenue) values ('2016-03-01', 802, 702, 0, 70);
insert into user_view_multi_agg.SalesTable_ProdLine_SalesPerson_Year (sales_date, prod_line_id, emp_id, discount, revenue) values ('2017-03-01', 803, 701, 0, 40);
insert into base_view.ProductDescription (from_z, thru_z, prod_id, prod_description) values ('2020-01-01 00:00:00', '9999-12-31 00:00:00', 901, 'Widget v2');
insert into base_view.ProductDescription (from_z, thru_z, prod_id, prod_description) values ('2015-01-01 00:00:00', '2020-01-01 00:00:00', 901, 'Widget v1');
insert into base_view.ProductDescription (from_z, thru_z, prod_id, prod_description) values ('2015-01-01 00:00:00', '9999-12-31 00:00:00', 902, 'Gadget');
select "product_0".prod_id as "Product ID", concat("productdescription_0".prod_description, ':', 'abc') as "Product Description", sum("root".revenue) as "Revenue/Total Price Sum" from user_view_multi_agg.SalesTable_Product_Month as "root" left outer join base_view.Product as "product_0" on ("root".product_id = "product_0".prod_id) left outer join (select "productdescription_1".prod_description as prod_description, "productdescription_1".prod_id as prod_id from base_view.ProductDescription as "productdescription_1" where "productdescription_1".from_z <= '2021-01-01' and "productdescription_1".thru_z > '2021-01-01') as "productdescription_0" on ("product_0".prod_id = "productdescription_0".prod_id) group by "Product ID","Product Description";
SELECT t3.prod_id AS "Product ID", concat(t3.Product_To_Description_prod_description, ':', 'abc') AS "Product Description", CAST(SUM(t0.revenue) AS DOUBLE) AS "Revenue/Total Price Sum"
FROM "user_view_multi_agg"."SalesTable_Product_Month" AS t0
LEFT OUTER JOIN (
  SELECT t1.prod_id AS prod_id, t2.prod_description AS Product_To_Description_prod_description
  FROM "base_view"."Product" AS t1
  LEFT OUTER JOIN "base_view"."ProductDescription" AS t2 ON t1.prod_id = t2.prod_id
) AS t3 ON t0.product_id = t3.prod_id
GROUP BY t3.prod_id, concat(t3.Product_To_Description_prod_description, ':', 'abc')
;
